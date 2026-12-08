#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <sys/syscall.h>
#include <errno.h>

int main(void) {
    unsigned char params[120];
    memset(params, 0, sizeof(params));
    long fd = syscall(425, 8, params); /* __NR_io_uring_setup */
    if (fd >= 0) {
        printf("io_uring_setup OK fd=%ld (features=%u)\n", fd, *(unsigned *)(params + 8));
        close((int)fd);
        return 0;
    }
    printf("io_uring_setup failed errno=%d (%s)\n", errno, strerror(errno));
    return 1;
}
