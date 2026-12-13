#include "SocketUtils.h"
#include <mstcpip.h>

// Inicijalizacija WinSock biblioteke
bool InitializeSockets()
{
    WSADATA wsaData;

    int result = WSAStartup(
        MAKEWORD(2, 2),
        &wsaData
    );

    return result == 0;
}

// Oslobadjanje WinSock resursa
void CleanupSockets()
{
    WSACleanup();
}

// Detekcija prekida TCP konekcije
bool EnableKeepAlive(SOCKET socket)
{
    if (socket == INVALID_SOCKET)
        return false;

    BOOL enabled = TRUE;

    if (setsockopt(
        socket,
        SOL_SOCKET,
        SO_KEEPALIVE,
        (const char*)&enabled,
        sizeof(enabled)) == SOCKET_ERROR)
    {
        return false;
    }

    tcp_keepalive settings = {};

    settings.onoff = 1;
    settings.keepalivetime = 5000;
    settings.keepaliveinterval = 1000;

    DWORD bytesReturned = 0;

    int result = WSAIoctl(
        socket,
        SIO_KEEPALIVE_VALS,
        &settings,
        sizeof(settings),
        nullptr,
        0,
        &bytesReturned,
        nullptr,
        nullptr
    );

    return result != SOCKET_ERROR;
}

// Slanje svih bajtova
bool sendAll(
    SOCKET socket,
    const void* data,
    int length)
{
    if (length < 0 ||
        (length > 0 && data == nullptr))
        return false;

    const char* buffer = (const char*)data;

    int totalSent = 0;

    while (totalSent < length)
    {
        int sent = send(
            socket,
            buffer + totalSent,
            length - totalSent,
            0
        );

        if (sent == SOCKET_ERROR || sent == 0)
            return false;

        totalSent += sent;
    }

    return true;
}

// Prijem svih bajtova
bool recvAll(
    SOCKET socket,
    void* buffer,
    int length)
{
    if (length < 0 ||
        (length > 0 && buffer == nullptr))
        return false;

    char* data = (char*)buffer;

    int totalReceived = 0;

    while (totalReceived < length)
    {
        int received = recv(
            socket,
            data + totalReceived,
            length - totalReceived,
            0
        );

        if (received == SOCKET_ERROR ||
            received == 0)
            return false;

        totalReceived += received;
    }

    return true;
}