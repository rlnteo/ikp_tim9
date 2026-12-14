#pragma once

#include <winsock2.h>
#include <ws2tcpip.h>

#pragma comment(lib, "Ws2_32.lib")

// Inicijalizuje WinSock biblioteku.
// Vraca true ako je inicijalizacija uspjesna.
bool InitializeSockets();

// Oslobadja resurse WinSock biblioteke.
void CleanupSockets();

// Aktivira TCP keep-alive za dati soket.
// Vraca true ako je podesavanje uspjesno.
bool EnableKeepAlive(SOCKET socket);

// Salje svih length bajtova iz data bafera.
// Vraca false pri gresci ili prekidu konekcije.
bool sendAll(
    SOCKET socket,
    const void* data,
    int length
);

// Prima svih length bajtova u odredisni bafer.
// Vraca false pri gresci ili prekidu konekcije.
bool recvAll(
    SOCKET socket,
    void* buffer,
    int length
);