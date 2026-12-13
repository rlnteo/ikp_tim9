#pragma once

#include <winsock2.h>
#include <ws2tcpip.h>

#pragma comment(lib, "Ws2_32.lib")

bool InitializeSockets();

void CleanupSockets();

bool EnableKeepAlive(SOCKET socket);

bool sendAll(
    SOCKET socket,
    const void* data,
    int length
);

bool recvAll(
    SOCKET socket,
    void* buffer,
    int length
);