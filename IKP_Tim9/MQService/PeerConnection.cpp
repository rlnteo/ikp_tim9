#include "PeerConnection.h"
#include <stdio.h>

SOCKET CreatePeerListener(
    unsigned short port)
{
    SOCKET listenSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (listenSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(
        listenSocket,
        (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(listenSocket);
        return INVALID_SOCKET;
    }

    if (listen(
        listenSocket,
        SOMAXCONN) == SOCKET_ERROR)
    {
        closesocket(listenSocket);
        return INVALID_SOCKET;
    }

    printf("Peer listener started on port %u\n",
        (unsigned int)port);

    return listenSocket;
}

SOCKET AcceptPeerConnection(
    SOCKET listenSocket)
{
    if (listenSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    SOCKET peerSocket = accept(
        listenSocket,
        nullptr,
        nullptr
    );

    if (peerSocket != INVALID_SOCKET)
    {
        printf("Peer service connected.\n");
    }

    return peerSocket;
}

SOCKET ConnectToPeer(
    const char* ipAddress,
    unsigned short port)
{
    if (ipAddress == nullptr)
        return INVALID_SOCKET;

    SOCKET peerSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (peerSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(port);

    if (inet_pton(
        AF_INET,
        ipAddress,
        &address.sin_addr) != 1)
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    if (connect(
        peerSocket,
        (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(peerSocket);
        return INVALID_SOCKET;
    }

    printf("Connected to peer service.\n");

    return peerSocket;
}