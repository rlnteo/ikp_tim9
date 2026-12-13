#pragma once

#include "../Common/SocketUtils.h"
#include "QueueManager.h"

constexpr unsigned short PEER_PORT = 5601;

SOCKET CreatePeerListener(
    unsigned short port
);

SOCKET AcceptPeerConnection(
    SOCKET listenSocket
);

SOCKET ConnectToPeer(
    const char* ipAddress,
    unsigned short port
);

struct PeerContext
{
    SOCKET socket;
    QueueManager* manager;
    volatile LONG running;
    HANDLE sendEvent;
};

DWORD WINAPI PeerCommunicationThread(
    LPVOID parameter
);