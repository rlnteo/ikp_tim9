#pragma once

#include "../Common/SocketUtils.h"
#include "../Common/Protocol.h"
#include "QueueManager.h"

constexpr unsigned short PEER_PORT = 5601;
constexpr DWORD PEER_RECONNECT_DELAY = 2000;

struct PeerContext
{
    SOCKET socket;
    QueueManager* manager;
    volatile LONG running;
    HANDLE sendEvent;
    CRITICAL_SECTION socketSendLock;
};

struct PeerReconnectContext
{
    QueueManager* manager;
    int mode;
    char ipAddress[64];
    volatile LONG running;

    HANDLE stopEvent;
};

SOCKET CreatePeerListener(
    unsigned short port
);

SOCKET AcceptPeerConnection(
    SOCKET listener
);

SOCKET ConnectToPeer(
    const char* ipAddress,
    unsigned short port
);

DWORD WINAPI PeerCommunicationThread(
    LPVOID parameter
);

DWORD WINAPI PeerReconnectThread(
    LPVOID parameter
);

bool SendPeerPacket(
    PeerContext* context,
    const ProtocolHeader* header,
    const void* payload
);