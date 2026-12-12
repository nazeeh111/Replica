/* Study-only synchronous adapter for a disposable server with --port 0.
 * Tokens come exclusively from the synthetic probe generator. No listener,
 * service semantics or persistent state live here. Each VM_Call dispatches
 * a native Valkey command and returns its actual RESP2 reply. */
#include "valkeymodule.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int permitted(const char *name) {
    const char *allowed[] = {"INFO", "DBSIZE", "XGROUP", "XADD", "XREADGROUP",
                             "XACK", "XDEL", "XRANGE", "XPENDING", "XINFO", NULL};
    for (int i = 0; allowed[i]; ++i)
        if (strcmp(allowed[i], name) == 0) return 1;
    return 0;
}

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (ValkeyModule_Init(ctx, "replicastudy", 1, VALKEYMODULE_APIVER_1) != VALKEYMODULE_OK)
        return VALKEYMODULE_ERR;
    if (argc != 1 || strcmp(ValkeyModule_StringPtrLen(argv[0], NULL), "study-only"))
        return VALKEYMODULE_ERR;
    char line[4096];
    while (fgets(line, sizeof line, stdin)) {
        if (!strchr(line, '\n')) return VALKEYMODULE_ERR;
        char *pos = NULL, *name = strtok_r(line, " \n", &pos);
        if (!name || !permitted(name)) return VALKEYMODULE_ERR;
        ValkeyModuleString *args[16];
        size_t n = 0;
        for (char *s = strtok_r(NULL, " \n", &pos); s; s = strtok_r(NULL, " \n", &pos)) {
            if (n == 16) return VALKEYMODULE_ERR;
            args[n++] = ValkeyModule_CreateString(ctx, s, strlen(s));
        }
        ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, name, "vE", args, n);
        for (size_t i = 0; i < n; ++i) ValkeyModule_FreeString(ctx, args[i]);
        if (!reply) return VALKEYMODULE_ERR;
        size_t size = 0;
        const char *resp = ValkeyModule_CallReplyProto(reply, &size);
        if (!resp || fwrite(resp, 1, size, stdout) != size || fflush(stdout))
            return VALKEYMODULE_ERR;
        ValkeyModule_FreeCallReply(reply);
    }
    /* On EOF return to normal startup, which exits because there is no listener. */
    return VALKEYMODULE_OK;
}
