/* 头文件的独立 C 编译检查:不链接库,只验证声明/签名/常量。
 * make sdk-c-header 会以 -Wall -Wextra -Werror 编译它。
 */
#include "linkx.h"

#include <stddef.h>

_Static_assert(LINKX_C_ABI_VERSION == 1u, "C ABI version changed without updating header");
_Static_assert(LINKX_ERR_INVALID_REQUEST < 0, "error codes must be negative");

static void check_signatures(void) {
    LinkxClient *(*new_fn)(const char *, uint16_t, const char *) = linkx_client_new;
    LinkxClient *(*new_json_fn)(const char *) = linkx_client_new_with_config;
    int32_t (*post_fn)(const LinkxClient *, const uint8_t *, size_t) = linkx_client_post;
    int32_t (*next_fn)(const LinkxClient *, LinkxBuf *) = linkx_client_next_reply;
    int32_t (*wait_fn)(const LinkxClient *, uint32_t, LinkxBuf *) = linkx_client_wait_reply;
    void (*free_reply_fn)(LinkxBuf *) = linkx_reply_free;
    void (*free_client_fn)(LinkxClient *) = linkx_client_free;
    const char *(*last_error_fn)(void) = linkx_last_error;
    uint32_t (*abi_fn)(void) = linkx_abi_version;
    const char *(*version_fn)(void) = linkx_version;

    (void)new_fn;
    (void)new_json_fn;
    (void)post_fn;
    (void)next_fn;
    (void)wait_fn;
    (void)free_reply_fn;
    (void)free_client_fn;
    (void)last_error_fn;
    (void)abi_fn;
    (void)version_fn;
}

int main(void) {
    check_signatures();
    return 0;
}
