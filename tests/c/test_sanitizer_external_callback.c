/* Client bootstrap accepts a foreign callback at the start of an executable
 * page. The preceding page is inaccessible, so a type metadata probe faults. */

#include <stdint.h>
#include <string.h>

#include <unistd.h>

#ifdef __x86_64__
#include <sys/mman.h> // NOLINT(portability-restrict-system-includes)
#endif

#include "kith/client/client.h"
#include "kith/proto/proto.h"
#include "kith/types.h"
#include "kith/version.h"

#ifdef __x86_64__
static int invoke_callback(uint8_t *entry)
{
    kith_proto_params_t proto_params = {
        .size = sizeof(proto_params),
        .abi_version = KITH_ABI_VERSION,
    };
    kith_client_params_t params = {.size = sizeof(params), .abi_version = KITH_ABI_VERSION};
    kith_proto_t *proto = nullptr;
    kith_client_t *client = nullptr;
    if (kith_proto_create(&proto_params, nullptr, &proto) != 0)
    {
        return 1;
    }
    if (kith_client_create(&params, proto, nullptr, nullptr, &client) != 0)
    {
        kith_proto_destroy(proto);
        return 1;
    }

    kith_client_bootstrap_step_t step = {};
    static_assert(sizeof(step.on_enter) == sizeof(entry), "callback pointer width");
    memcpy(&step.on_enter, &entry, sizeof(entry));
    // A nonzero callback result parks the bootstrap in the failed state.
    bool failed = kith_client_configure_bootstrap(client, &step, 1) != 0 ||
                  kith_client_on_connected(client, 0) != -(int)KITH_ESTATE;
    kith_client_destroy(client);
    kith_proto_destroy(proto);
    return failed ? 1 : 0;
}
#endif

int main(void)
{
#ifdef __x86_64__
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0)
    {
        return 1;
    }
    size_t page = (size_t)page_size;
    uint8_t *region = mmap(nullptr, page * 2u, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (region == MAP_FAILED)
    {
        return 1;
    }
    uint8_t *entry = region + page;
    if (mprotect(entry, page, PROT_READ | PROT_WRITE) != 0)
    {
        (void)munmap(region, page * 2u);
        return 1;
    }
    // endbr64; mov eax, 7; ret
    static const uint8_t stub[] = {0xf3, 0x0f, 0x1e, 0xfa, 0xb8, 0x07, 0x00, 0x00, 0x00, 0xc3};
    memcpy(entry, stub, sizeof(stub));
    if (mprotect(entry, page, PROT_READ | PROT_EXEC) != 0)
    {
        (void)munmap(region, page * 2u);
        return 1;
    }
    int result = invoke_callback(entry);
    (void)munmap(region, page * 2u);
    return result;
#else
    // The executable trampoline bytes are x86-64.
    return 0;
#endif
}
