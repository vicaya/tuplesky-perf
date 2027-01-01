// Emulated WAN: a TUN in each of three namespaces, and every packet given back in the
// destination's after half the pair's round trip.  delay AB AC BC  (ms, round trips)
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <fcntl.h>
#include <linux/if.h>
#include <linux/if_tun.h>
#include <pthread.h>
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/prctl.h>
#include <time.h>
#include <unistd.h>
#define CAP (1 << 16)
#define MTU 1600
typedef struct { uint64_t at; int n; unsigned char b[MTU]; } Pkt;
typedef struct { Pkt *q; unsigned head, tail; pthread_mutex_t m; pthread_cond_t c; uint64_t d; int to; unsigned long lost; } Link;
static double loss; /* WAN_LOSS: the part of all packets that never arrive */
static int fd[3]; static Link L[3][3];
static uint64_t now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1000000000ull + t.tv_nsec; }
static int tun(int i) {
  char p[64]; snprintf(p, sizeof p, "/var/run/netns/wan%d", i);
  int ns = open(p, O_RDONLY); if (ns < 0 || setns(ns, CLONE_NEWNET)) { perror(p); exit(1); }
  int f = open("/dev/net/tun", O_RDWR); struct ifreq r = {0}; r.ifr_flags = IFF_TUN | IFF_NO_PI; strcpy(r.ifr_name, "eth0");
  if (f < 0 || ioctl(f, TUNSETIFF, &r)) { perror("tun"); exit(1); }
  return f;
}
static void *reader(void *a) {
  long i = (long)a; unsigned char b[MTU]; unsigned seed = 7 + i;
  for (;;) {
    int n = read(fd[i], b, MTU); if (n < 20 || b[0] >> 4 != 4) continue;
    if (loss && (seed = seed * 1103515245u + 12345u) / 4294967296.0 < loss) continue;
    uint64_t t = now(); int to = b[19] - 1; if (to < 0 || to > 2 || to == i) continue;
    Link *l = &L[i][to]; pthread_mutex_lock(&l->m);
    if (l->tail - l->head < CAP) { Pkt *p = &l->q[l->tail++ % CAP]; p->at = t + l->d; p->n = n; memcpy(p->b, b, n); pthread_cond_signal(&l->c); } else l->lost++;
    pthread_mutex_unlock(&l->m);
  }
}
static void *writer(void *a) {
  Link *l = a; prctl(PR_SET_TIMERSLACK, 1000);
  for (;;) {
    pthread_mutex_lock(&l->m); while (l->head == l->tail) pthread_cond_wait(&l->c, &l->m);
    Pkt *p = &l->q[l->head % CAP]; pthread_mutex_unlock(&l->m);
    struct timespec t = {p->at / 1000000000ull, p->at % 1000000000ull}; clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &t, 0);
    if (write(fd[l->to], p->b, p->n) < 0) l->lost++;
    pthread_mutex_lock(&l->m); l->head++; pthread_mutex_unlock(&l->m);
  }
}
int main(int c, char **v) {
  double r[3][3] = {0}; r[0][1] = r[1][0] = atof(v[1]); r[0][2] = r[2][0] = atof(v[2]); r[1][2] = r[2][1] = atof(v[3]);
  if (getenv("WAN_LOSS")) loss = atof(getenv("WAN_LOSS"));
  for (int i = 0; i < 3; i++) fd[i] = tun(i);
  pthread_t t;
  for (long i = 0; i < 3; i++) for (int j = 0; j < 3; j++) if (i != j) {
    Link *l = &L[i][j]; l->q = malloc(sizeof(Pkt) * (size_t)CAP); l->d = r[i][j] / 2 * 1e6; l->to = j; pthread_mutex_init(&l->m, 0); pthread_cond_init(&l->c, 0); pthread_create(&t, 0, writer, l); }
  for (long i = 0; i < 3; i++) pthread_create(&t, 0, reader, (void *)i);
  puts("up"); fflush(stdout);
  for (;;) { sleep(5); for (int i = 0; i < 3; i++) for (int j = 0; j < 3; j++) if (L[i][j].lost) { printf("lost %d-%d %lu\n", i, j, L[i][j].lost); fflush(stdout); } }
}
