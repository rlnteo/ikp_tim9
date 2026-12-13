#pragma once

#include "../Common/SocketUtils.h"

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