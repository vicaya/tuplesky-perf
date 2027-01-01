// The region-loss demo's helper. One binary, a subcommand for each part:
//
//	nodes  creates simulated nodes of a region
//	beat   renews the nodes' leases as their kubelets would
//	probe  writes ConfigMaps at a steady rate and checks that no confirmed write is lost
//	watch  records when nodes and pods change state, by region
//	site   runs a command only while this site holds the replicated site lease
//	proxy  forwards to the first API server that is ready
//	burst  writes to an etcd endpoint at a rate and counts the answers by kind
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

func die(a ...any) { fmt.Fprintln(os.Stderr, a...); os.Exit(1) }
func must(err error) {
	if err != nil {
		die(err)
	}
}
func at() float64 { return float64(time.Now().UnixMicro()) / 1e6 }

// api is an HTTPS client with the admin certificate of a k3s kubeconfig.
type api struct {
	base string
	c    *http.Client
}

func newAPI(kubeconfig, server string, timeout time.Duration) *api {
	text, err := os.ReadFile(kubeconfig)
	must(err)
	field := func(k string) []byte {
		m := regexp.MustCompile(k + `: (\S+)`).FindSubmatch(text)
		if m == nil {
			die("no", k, "in", kubeconfig)
		}
		b, err := base64.StdEncoding.DecodeString(string(m[1]))
		must(err)
		return b
	}
	pair, err := tls.X509KeyPair(field("client-certificate-data"), field("client-key-data"))
	must(err)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(field("certificate-authority-data"))
	return &api{server, &http.Client{Timeout: timeout, Transport: &http.Transport{
		// HTTP/1.1, so a dead connection fails one request and not all of them.
		TLSClientConfig:     &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: pool, NextProtos: []string{"http/1.1"}},
		MaxIdleConnsPerHost: 256, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext}}}
}

func (a *api) do(ctx context.Context, method, path, kind string, body any) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	q, err := http.NewRequestWithContext(ctx, method, a.base+path, r)
	must(err)
	if kind != "" {
		q.Header.Set("Content-Type", kind)
	}
	resp, err := a.c.Do(q)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

type obj = map[string]any

func nodes(args []string) {
	f := flag.NewFlagSet("nodes", flag.ExitOnError)
	kc, server := f.String("kubeconfig", "", ""), f.String("server", "https://127.0.0.1:6443", "")
	region, n := f.String("region", "a", ""), f.Int("n", 10, "")
	must(f.Parse(args))
	a := newAPI(*kc, *server, 30*time.Second)
	var wg sync.WaitGroup
	sem, failed := make(chan struct{}, 24), atomic.Int64{}
	for i := 0; i < *n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			name := fmt.Sprintf("%s-%05d", *region, i)
			body := obj{"apiVersion": "v1", "kind": "Node",
				"metadata": obj{"name": name, "annotations": obj{"kwok.x-k8s.io/node": "fake"},
					"labels": obj{"kubernetes.io/hostname": name, "site": *region, "topology.kubernetes.io/region": *region, "topology.kubernetes.io/zone": *region}},
				"status": obj{"allocatable": obj{"cpu": "32", "memory": "256Gi", "pods": "110"}, "capacity": obj{"cpu": "32", "memory": "256Gi", "pods": "110"}}}
			for try := 0; ; try++ {
				code, b, err := a.do(context.Background(), "POST", "/api/v1/nodes", "application/json", body)
				if code == 201 || code == 409 {
					return
				}
				if try == 5 {
					failed.Add(1)
					fmt.Println("node", name, code, err, string(b))
					return
				}
				time.Sleep(time.Second)
			}
		}()
	}
	wg.Wait()
	if failed.Load() > 0 {
		die(failed.Load(), "nodes not created")
	}
}

// beat renews node leases as kubelets do (k8s.io/component-helpers/apimachinery/lease): each from
// the version it last saw, with 4% jitter, up to five tries, and on a conflict it reads the lease
// again or creates it. So a node goes on when its lease store is a new, empty one. KWOK's does not.
func beat(args []string) {
	f := flag.NewFlagSet("beat", flag.ExitOnError)
	kc, server := f.String("kubeconfig", "", ""), f.String("server", "https://127.0.0.1:6443", "")
	region, n := f.String("region", "a", ""), f.Int("n", 10, "")
	every, out := f.Duration("every", 10*time.Second, ""), f.String("out", "beat.csv", "")
	must(f.Parse(args))
	a := newAPI(*kc, *server, 10*time.Second)
	file, err := os.Create(*out)
	must(err)
	w, mu := bufio.NewWriter(file), sync.Mutex{}
	fmt.Fprintln(w, "due,end,tries,code")
	go func() { // the run's end is a kill
		for range time.Tick(time.Second) {
			mu.Lock()
			must(w.Flush())
			mu.Unlock()
		}
	}()
	const all = "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases"
	renew := func(name string, version *string) int {
		call := func(method, path string) int {
			meta := obj{"name": name, "namespace": "kube-node-lease"}
			if method == "PUT" {
				meta["resourceVersion"] = *version
			}
			var body any
			if method != "GET" {
				body = obj{"apiVersion": "coordination.k8s.io/v1", "kind": "Lease", "metadata": meta, "spec": obj{
					"holderIdentity": name, "leaseDurationSeconds": int((4 * *every).Seconds()), "renewTime": time.Now().UTC().Format("2006-01-02T15:04:05.000000Z")}}
			}
			code, b, _ := a.do(context.Background(), method, path, "application/json", body)
			if code == 200 || code == 201 {
				var got struct {
					Metadata struct{ ResourceVersion string }
				}
				must(json.Unmarshal(b, &got))
				*version = got.Metadata.ResourceVersion
			}
			return code
		}
		if *version != "" {
			code := call("PUT", all+"/"+name)
			if code != 409 && code != 404 {
				return code
			}
		}
		code := call("GET", all+"/"+name)
		if code == 404 {
			return call("POST", all)
		} else if code == 200 {
			return call("PUT", all+"/"+name)
		}
		return code
	}
	for i := 0; i < *n; i++ {
		go func() {
			name, version := fmt.Sprintf("%s-%05d", *region, i), ""
			time.Sleep(*every * time.Duration(i) / time.Duration(*n))
			for {
				due, tries, code := time.Now(), 0, 0
				for tries < 5 && code != 200 && code != 201 {
					if tries++; tries > 1 {
						time.Sleep(100 * time.Millisecond)
					}
					code = renew(name, &version)
				}
				mu.Lock()
				fmt.Fprintf(w, "%.6f,%.6f,%d,%d\n", float64(due.UnixMicro())/1e6, at(), tries, code)
				mu.Unlock()
				time.Sleep(time.Until(due.Add(*every + time.Duration(rand.Float64()*0.04*float64(*every)))))
			}
		}()
	}
	select {}
}

// probe: each writer owns one ConfigMap and sets a counter in it once a tick, whether or not
// the last write took longer. Latency is from the tick, so a stall counts in full. After the run
// every counter must be at least the last one confirmed.
func probe(args []string) {
	f := flag.NewFlagSet("probe", flag.ExitOnError)
	kc, server := f.String("kubeconfig", "", ""), f.String("server", "https://127.0.0.1:6443", "")
	id, writers := f.String("id", "a", ""), f.Int("writers", 20, "")
	every, secs := f.Duration("every", time.Second, ""), f.Float64("secs", 30, "")
	out, size := f.String("out", "probe.csv", ""), f.Int("bytes", 512, "")
	timeout := f.Duration("timeout", 2*time.Second, "how long a try may take before the next")
	must(f.Parse(args))
	a := newAPI(*kc, *server, *timeout)
	file, err := os.Create(*out)
	must(err)
	w, mu := bufio.NewWriter(file), sync.Mutex{}
	fmt.Fprintln(w, "due,end,tries,code")
	name := func(i int) string { return fmt.Sprintf("/api/v1/namespaces/default/configmaps/probe-%s-%d", *id, i) }
	pad := strings.Repeat("x", *size)
	for i := 0; i < *writers; i++ {
		code, b, err := a.do(context.Background(), "POST", "/api/v1/namespaces/default/configmaps", "application/json",
			obj{"metadata": obj{"name": fmt.Sprintf("probe-%s-%d", *id, i)}, "data": obj{"seq": "0", "pad": pad}})
		if code != 201 && code != 409 {
			die("create", code, string(b), err)
		}
	}
	confirmed := make([]int, *writers)
	start := time.Now().Add(200 * time.Millisecond)
	end := start.Add(time.Duration(*secs * float64(time.Second)))
	base := int(start.Unix()) * 1000
	var wg sync.WaitGroup
	for i := 0; i < *writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			due := start.Add(*every * time.Duration(i) / time.Duration(*writers))
			for seq := base; due.Before(end); seq++ {
				time.Sleep(time.Until(due))
				tries, last := 0, ""
				for {
					tries++
					code, _, err := a.do(context.Background(), "PATCH", name(i), "application/merge-patch+json", obj{"data": obj{"seq": fmt.Sprint(seq)}})
					if last = fmt.Sprint(code); code == 200 {
						confirmed[i] = seq
						break
					}
					if err != nil {
						last = "error"
					}
					if time.Since(due) > 60*time.Second {
						break
					}
					time.Sleep(100 * time.Millisecond)
				}
				mu.Lock()
				fmt.Fprintf(w, "%.6f,%.6f,%d,%s\n", float64(due.UnixMicro())/1e6, at(), tries, last)
				mu.Unlock()
				due = due.Add(*every)
			}
		}()
	}
	wg.Wait()
	must(w.Flush())
	lost := 0
	for i := range confirmed {
		_, b, err := a.do(context.Background(), "GET", name(i), "", nil)
		must(err)
		var got struct {
			Data struct {
				Seq int `json:"seq,string"`
			}
		}
		must(json.Unmarshal(b, &got))
		if got.Data.Seq < confirmed[i] {
			lost++
			fmt.Printf("LOST %s: confirmed %d, found %d\n", name(i), confirmed[i], got.Data.Seq)
		}
	}
	fmt.Printf("{\"id\":%q,\"lost\":%d,\"checked\":%d}\n", *id, lost, len(confirmed))
}

// watch writes a line whenever the count of ready nodes or running pods of a region changes.
func watch(args []string) {
	f := flag.NewFlagSet("watch", flag.ExitOnError)
	kc, server, out := f.String("kubeconfig", "", ""), f.String("server", "https://127.0.0.1:6443", ""), f.String("out", "watch.csv", "")
	must(f.Parse(args))
	a := newAPI(*kc, *server, 0)
	file, err := os.Create(*out)
	must(err)
	var mu sync.Mutex
	state, counts, dirty := map[string]string{}, map[string]int{}, map[string]bool{}
	set := func(key, v string) { // v: the counter that this object adds to, "" for none
		mu.Lock()
		defer mu.Unlock()
		if old := state[key]; old != v {
			if old != "" {
				counts[old]--
				dirty[old] = true
			}
			if v != "" {
				counts[v]++
				dirty[v] = true
				state[key] = v
			} else {
				delete(state, key)
			}
		}
	}
	type meta struct {
		Metadata struct {
			Name, ResourceVersion string
			DeletionTimestamp     *string
			Labels                map[string]string
		}
		Spec struct {
			NodeName string
			Taints   []any
		}
		Status struct {
			Phase      string
			Conditions []struct{ Type, Status string }
		}
	}
	open := func(m meta) string { // where pods may go
		if len(m.Spec.Taints) > 0 {
			return ""
		}
		return "open-" + m.Metadata.Labels["site"]
	}
	kinds := map[string]func(m meta) string{
		"nodes": func(m meta) string {
			for _, c := range m.Status.Conditions {
				if c.Type == "Ready" && c.Status == "True" {
					return "nodes-" + m.Metadata.Labels["site"]
				}
			}
			return ""
		},
		"pods": func(m meta) string {
			if m.Metadata.DeletionTimestamp != nil || m.Status.Phase != "Running" {
				return ""
			}
			return "pods-" + strings.SplitN(m.Spec.NodeName, "-", 2)[0]
		},
	}
	for kind, class := range kinds {
		go func() {
			for ; ; time.Sleep(200 * time.Millisecond) {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				code, b, err := a.do(ctx, "GET", "/api/v1/"+kind, "", nil)
				cancel()
				if err != nil || code != 200 {
					continue
				}
				var list struct {
					Metadata struct{ ResourceVersion string }
					Items    []meta
				}
				if json.Unmarshal(b, &list) != nil {
					continue
				}
				seen := map[string]bool{}
				for _, m := range list.Items {
					seen[kind+m.Metadata.Name] = true
					set(kind+m.Metadata.Name, class(m))
					if kind == "nodes" {
						set("open"+m.Metadata.Name, open(m))
					}
				}
				mu.Lock()
				gone := []string{}
				for k := range state {
					if strings.HasPrefix(k, kind) && !seen[k] {
						gone = append(gone, k)
					}
				}
				mu.Unlock()
				for _, k := range gone {
					set(k, "")
				}
				q, _ := http.NewRequest("GET", a.base+"/api/v1/"+kind+"?watch=1&allowWatchBookmarks=true&resourceVersion="+list.Metadata.ResourceVersion, nil)
				resp, err := a.c.Do(q)
				if err != nil {
					continue
				}
				for dec := json.NewDecoder(resp.Body); ; {
					var e struct {
						Type   string
						Object meta
					}
					if dec.Decode(&e) != nil || e.Type == "ERROR" {
						break
					}
					switch e.Type {
					case "DELETED":
						set(kind+e.Object.Metadata.Name, "")
					case "ADDED", "MODIFIED":
						set(kind+e.Object.Metadata.Name, class(e.Object))
						if kind == "nodes" {
							set("open"+e.Object.Metadata.Name, open(e.Object))
						}
					}
				}
				resp.Body.Close()
			}
		}()
	}
	for range time.Tick(100 * time.Millisecond) {
		mu.Lock()
		for k := range dirty {
			fmt.Fprintf(file, "%.3f,%s,%d\n", at(), k, counts[k])
		}
		clear(dirty)
		mu.Unlock()
	}
}

// site holds one key in the replicated store, the site lease, and runs the command only while
// it does. Time is each machine's own steady clock; only the rate of the clocks matters.
//
//   - The holder renews every `renew`. A renewal counts from when it was sent. Without one for
//     `hold`, it kills the command at once.
//   - Another site takes the lease only when its last renewal was sent more than `ttl` > `hold`
//     ago. It knows by when that was without a common clock: a renewal says how long its sender
//     had run, and one that the sender wrote d later than another that was seen at t was sent by
//     t+d. A site that counted from when it saw the last one would start again at the renewal
//     that the store shows only once it has recovered.
func site(args []string) {
	f := flag.NewFlagSet("site", flag.ExitOnError)
	ep, id, key := f.String("etcd", "https://127.0.0.1:2379", ""), f.String("id", "a", ""), f.String("key", "/site/active", "")
	ca, cert, ck := f.String("ca", "", ""), f.String("cert", "", ""), f.String("cert-key", "", "")
	tell := f.String("tell", "", "an address that answers 200 while this site is the active one")
	first := f.String("first", "", "a shell command to run when the site becomes the active one")
	renew, hold, ttl := f.Duration("renew", time.Second, ""), f.Duration("hold", 4*time.Second, ""), f.Duration("ttl", 5*time.Second, "")
	must(f.Parse(args))
	runtime.LockOSThread() // the child dies with the thread that started it
	c := dial(*ep, *ca, *cert, *ck)
	say := func(a ...any) { fmt.Printf("%.3f site %s: %s\n", at(), *id, strings.TrimSpace(fmt.Sprintln(a...))) }
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM, syscall.SIGINT)
	var child *exec.Cmd
	stop := func(why string) {
		if child != nil {
			_ = syscall.Kill(-child.Process.Pid, syscall.SIGKILL)
			_ = child.Wait()
			say("stopped the control plane:", why)
			child = nil
		}
	}
	// Kills on time whatever the renewal is waiting for.
	var mu sync.Mutex
	var validUntil time.Time
	go func() {
		for range time.Tick(20 * time.Millisecond) {
			mu.Lock()
			if child != nil && time.Now().After(validUntil) {
				stop("the site lease was not renewed in time")
			}
			mu.Unlock()
		}
	}()
	if *tell != "" {
		go func() {
			must(http.ListenAndServe(*tell, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if child == nil || time.Now().After(validUntil) {
					w.WriteHeader(503)
				}
			})))
		}()
	}
	var sender string
	var seenAt time.Time // the last renewal was sent by then
	var origin time.Time // and its sender had started by then
	began := time.Now()
	tick := time.NewTicker(*renew)
	for {
		sent := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), *hold/2)
		got, err := c.Get(ctx, *key)
		if err == nil {
			mine, rev := false, int64(0)
			if len(got.Kvs) > 0 {
				kv := got.Kvs[0]
				rev = kv.ModRevision
				who, ran := "", int64(0) // "a 18f2c7 52000": site, when it started (a name), ms since
				if at := strings.LastIndexByte(string(kv.Value), ' '); at > 0 {
					who = string(kv.Value[:at])
					_, err := fmt.Sscan(string(kv.Value[at:]), &ran)
					must(err)
				}
				mine = strings.HasPrefix(who, *id+" ")
				if start := time.Now().Add(-time.Duration(ran) * time.Millisecond); who != sender || start.Before(origin) {
					sender, origin = who, start
				}
				seenAt = origin.Add(time.Duration(ran) * time.Millisecond)
			}
			if mine || rev == 0 || time.Since(seenAt) > *ttl {
				value := fmt.Sprintf("%s %x %d", *id, began.UnixNano(), sent.Sub(began).Milliseconds()+1)
				txn := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(*key), "=", rev)).Then(clientv3.OpPut(*key, value))
				if rev != 0 {
					txn = txn.Else(clientv3.OpGet(*key)) // the shape of an API server's update
				}
				done, err := txn.Commit()
				if err != nil {
					say("renewal:", err)
				} else if done.Succeeded {
					mu.Lock()
					validUntil = sent.Add(*hold)
					if child == nil && time.Now().Before(validUntil) {
						if *first != "" {
							out, err := exec.Command("sh", "-c", *first).CombinedOutput()
							say("first:", string(out), err)
						}
						child = exec.Command(f.Arg(0), f.Args()[1:]...)
						child.Stdout, child.Stderr = os.Stderr, os.Stderr
						child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
						must(child.Start())
						say("holds the site lease, started the control plane")
					}
					mu.Unlock()
				}
			}
			if !mine && rev != 0 {
				mu.Lock()
				if child != nil && sent.After(validUntil.Add(-*hold)) {
					stop("another site holds the lease")
				}
				mu.Unlock()
			}
		} else {
			say("store:", err)
		}
		cancel()
		select {
		case <-tick.C:
		case <-term:
			mu.Lock()
			stop("asked to")
			return
		}
	}
}

// proxy gives a region's nodes one address for the API server, as a k3s agent does.
func proxy(args []string) {
	f := flag.NewFlagSet("proxy", flag.ExitOnError)
	listen, to := f.String("listen", "127.0.0.1:8443", ""), f.String("to", "", "addresses in order of preference")
	check := f.String("check", "https://%s:6443/readyz", "what answers 200 at the address to use")
	must(f.Parse(args))
	ready := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}} // a health check, which carries nothing
	var active atomic.Value
	active.Store("")
	var mu sync.Mutex
	open := map[net.Conn]string{}
	go func() {
		for ; ; time.Sleep(250 * time.Millisecond) {
			found := ""
			for _, s := range strings.Split(*to, ",") {
				resp, err := ready.Get(fmt.Sprintf(*check, s))
				if err != nil {
					continue
				}
				resp.Body.Close()
				if resp.StatusCode == 200 || resp.StatusCode == 401 || resp.StatusCode == 403 {
					found = s
					break
				}
			}
			if found != active.Load().(string) {
				fmt.Printf("%.3f proxy: %q -> %q\n", at(), active.Load(), found)
				active.Store(found)
				mu.Lock()
				for c, s := range open {
					if s != found {
						c.Close()
					}
				}
				mu.Unlock()
			}
		}
	}()
	l, err := net.Listen("tcp", *listen)
	must(err)
	for {
		in, err := l.Accept()
		must(err)
		go func() {
			defer in.Close()
			s := active.Load().(string)
			if s == "" {
				return
			}
			up, err := net.DialTimeout("tcp", s+":6443", 2*time.Second)
			if err != nil {
				return
			}
			defer up.Close()
			mu.Lock()
			open[up] = s
			mu.Unlock()
			go func() { _, _ = io.Copy(up, in); up.Close() }()
			_, _ = io.Copy(in, up)
			mu.Lock()
			delete(open, up)
			mu.Unlock()
		}()
	}
}

// dial connects to an etcd endpoint, with a client certificate if one is given.
func dial(ep, ca, cert, key string) *clientv3.Client {
	var conf *tls.Config
	if ca != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		must(err)
		pem, err := os.ReadFile(ca)
		must(err)
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(pem)
		conf = &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: pool}
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{ep}, TLS: conf, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
	must(err)
	return c
}

// burst creates a key for each write, as an API server would, and gives up on one after `timeout`.
func burst(args []string) {
	f := flag.NewFlagSet("burst", flag.ExitOnError)
	ep, ca, cert, ck := f.String("etcd", "", ""), f.String("ca", "", ""), f.String("cert", "", ""), f.String("cert-key", "", "")
	n, rate, timeout := f.Int("n", 100, ""), f.Float64("rate", 300, "writes a second"), f.Duration("timeout", 2*time.Second, "")
	must(f.Parse(args))
	c := dial(*ep, *ca, *cert, *ck)
	var wg sync.WaitGroup
	var mu sync.Mutex
	kinds, run := map[string]int{}, time.Now().UnixNano()
	for i := 0; i < *n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), *timeout)
			defer cancel()
			key := fmt.Sprintf("/registry/burst/%d-%d", run, i)
			_, err := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).Then(clientv3.OpPut(key, "v")).Else(clientv3.OpGet(key)).Commit()
			mu.Lock()
			defer mu.Unlock()
			if kinds[fmt.Sprint(err)]++; err == nil {
				return
			}
		}()
		time.Sleep(time.Duration(float64(time.Second) / *rate))
	}
	wg.Wait()
	for k, v := range kinds {
		fmt.Printf("%6d %s\n", v, strings.Replace(k, "<nil>", "ok", 1))
	}
}

func main() {
	if len(os.Args) < 2 {
		die("usage: tool nodes|beat|probe|watch|site|proxy|burst ...")
	}
	map[string]func([]string){"nodes": nodes, "beat": beat, "probe": probe, "watch": watch, "site": site, "proxy": proxy, "burst": burst}[os.Args[1]](os.Args[2:])
}
