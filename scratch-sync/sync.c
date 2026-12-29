#define _GNU_SOURCE
// Appends with fdatasync into a log file, preallocated (fallocate) or written
// with zeroes ahead, alone or beside a second file synced every PERIOD ms.
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
static double now(void){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1e3+t.tv_nsec/1e6;}
static int cmp(const void*a,const void*b){double x=*(double*)a,y=*(double*)b;return x<y?-1:x>y;}
static volatile int stop;static const char*dir;static int period;static int grow;
static void*other(void*_){char p[512];snprintf(p,512,"%s/proj",dir);int fd=open(p,O_RDWR|O_CREAT|O_TRUNC,0644);
 static char b[65536];memset(b,1,sizeof b);long sz=64L<<20;for(long o=0;o<sz;o+=sizeof b)if(pwrite(fd,b,sizeof b,o)<0)perror("w");fsync(fd);
 unsigned s=7;long end=sz;while(!stop){usleep(period*1000);for(int i=0;i<16;i++)if(pwrite(fd,b,4096,(rand_r(&s)%(sz/4096))*4096L)<0)perror("w");
  if(grow){if(pwrite(fd,b,65536,end)<0)perror("w");end+=65536;}
  fdatasync(fd);fdatasync(fd);}close(fd);unlink(p);return 0;}
int main(int c,char**v){dir=v[1];const char*mode=v[2];int size=atoi(v[3]);period=atoi(v[4]);grow=atoi(v[5]);double secs=atof(v[6]);int gap=c>7?atoi(v[7]):0;
 char p[512];snprintf(p,512,"%s/log",dir);unlink(p);int fd=open(p,O_RDWR|O_CREAT|O_TRUNC,0644);
 long ahead=2L<<20,cap=0,off=0;char*z=calloc(1,ahead);char*b;if(posix_memalign((void**)&b,4096,1<<20))return 1;memset(b,3,1<<20);
 pthread_t t;if(period)pthread_create(&t,0,other,0);if(period)sleep(1);
 static double d[4000000];long n=0;double t0=now();
 while(now()-t0<secs*1e3&&n<4000000){double a=now();
  if(off+size>cap){if(fallocate(fd,0,cap,ahead))perror("fallocate");if(!strcmp(mode,"zero")){if(pwrite(fd,z,ahead,cap)<0)perror("z");}cap+=ahead;}
  if(pwrite(fd,b,size,off)<0)perror("w");off+=size;fdatasync(fd);d[n++]=now()-a;if(gap)usleep(gap);}
 double el=now()-t0;stop=1;if(period)pthread_join(t,0);qsort(d,n,8,cmp);double sum=0;for(long i=0;i<n;i++)sum+=d[i];
 printf("%-5s size=%-6d other=%dms grow=%d n=%-7ld mean=%.3f p50=%.3f p90=%.3f p99=%.3f p999=%.3f max=%.2f ms  %.0f/s\n",mode,size,period,grow,n,sum/n,d[n/2],d[n*9/10],d[n*99/100],d[n*999/1000],d[n-1],n/el*1e3);
 close(fd);unlink(p);return 0;}
