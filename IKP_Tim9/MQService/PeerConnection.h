#pragma once

#include "../Common/SocketUtils.h"
#include "QueueManager.h"
#include "../Common/Protocol.h"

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
    CRITICAL_SECTION socketSendLock;
};

DWORD WINAPI PeerCommunicationThread(
    LPVOID parameter
);

bool SendPeerPacket(
    PeerContext* context,
    const ProtocolHeader* header,
    const void* payload
);