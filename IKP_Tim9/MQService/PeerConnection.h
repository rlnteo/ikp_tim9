#pragma once

#include "../Common/SocketUtils.h"
#include "QueueManager.h"
#include "../Common/Protocol.h"

constexpr unsigned short PEER_PORT = 5601;
constexpr DWORD PEER_RECONNECT_DELAY = 2000;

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

struct PeerReconnectContext
{
    QueueManager* manager;
    int mode;
    char ipAddress[64];
    volatile LONG running;
};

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