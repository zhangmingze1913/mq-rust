#include <arpa/inet.h>
#include <linux/if_packet.h>
#include <linux/if_ether.h>
#include <linux/ip.h>
#include <linux/tcp.h>
#include <net/if.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

/* Count TCP SYN segments on loopback and report whether the TCP Fast Open
 * option (kind 34) is present. Usage: tfo_sniff <port> <seconds> */
int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s <port> <seconds>\n", argv[0]);
        return 2;
    }
    int port = atoi(argv[1]);
    int seconds = atoi(argv[2]);

    int fd = socket(AF_PACKET, SOCK_RAW, htons(ETH_P_ALL));
    if (fd < 0) {
        perror("socket(AF_PACKET)");
        return 1;
    }
    struct sockaddr_ll sll;
    memset(&sll, 0, sizeof(sll));
    sll.sll_family = AF_PACKET;
    sll.sll_protocol = htons(ETH_P_ALL);
    sll.sll_ifindex = (int)if_nametoindex("lo");
    if (bind(fd, (struct sockaddr *)&sll, sizeof(sll)) < 0) {
        perror("bind");
        return 1;
    }

    long syns = 0, tfo = 0;
    time_t deadline = time(NULL) + seconds;
    while (time(NULL) < deadline) {
        unsigned char buf[4096];
        ssize_t n = recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) break;
        /* Loopback frames may carry a fake ethernet header; detect it. */
        int off = 0;
        if ((buf[0] >> 4) != 4 && ntohs(*(unsigned short *)(buf + 12)) == 0x0800) {
            off = 14;
        }
        struct iphdr *ip = (struct iphdr *)(buf + off);
        if (ip->version != 4 || ip->protocol != IPPROTO_TCP) continue;
        int ihl = ip->ihl * 4;
        if ((size_t)(off + ihl) + sizeof(struct tcphdr) > (size_t)n) continue;
        struct tcphdr *tcp = (struct tcphdr *)(buf + off + ihl);
        if (!(tcp->syn) || tcp->ack) continue;
        if (ntohs(tcp->dest) != port) continue;
        syns++;
        int doff = tcp->doff * 4;
        if (doff <= (int)sizeof(struct tcphdr)) continue;
        unsigned char *opt = buf + off + ihl + sizeof(struct tcphdr);
        int rem = doff - (int)sizeof(struct tcphdr);
        while (rem > 0) {
            int kind = opt[0];
            if (kind == 0) break;
            if (kind == 1) { opt++; rem--; continue; }
            if (rem < 2) break;
            int len = opt[1];
            if (len < 2 || len > rem) break;
            if (kind == 34) tfo++;
            opt += len;
            rem -= len;
        }
    }
    printf("tcp_syn=%ld tfo_option=%ld\n", syns, tfo);
    close(fd);
    return 0;
}
