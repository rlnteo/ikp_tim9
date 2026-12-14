
#pragma once

#include "../Common/SocketUtils.h"
#include "QueueManager.h"

constexpr unsigned short SERVER_PORT = 5600;

SOCKET CreateListeningSocket();

void RunClientServer(
    SOCKET listenSocket,
    QueueManager* manager,
    HANDLE stopEvent
);
