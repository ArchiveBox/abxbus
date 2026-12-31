#pragma once
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif
typedef struct abxbus_client abxbus_client;
// NULL embeds the Rust runtime. Non-NULL connects to an existing daemon.
abxbus_client *abxbus_connect(uint16_t version, const char *path);
// UTF-8 JSON in and out; release each returned string exactly once.
char *abxbus_request(const abxbus_client *client, const char *request);
void abxbus_release(char *reply);
// Disconnect only after all requests on this handle have returned.
void abxbus_disconnect(abxbus_client *client);
#ifdef __cplusplus
}
#endif
