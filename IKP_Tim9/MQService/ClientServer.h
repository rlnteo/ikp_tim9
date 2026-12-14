#pragma once

#include "../Common/SocketUtils.h"
#include "QueueManager.h"

// Port za povezivanje lokalnih klijenata.
constexpr unsigned short SERVER_PORT = 5600;

// Kreira lokalni serverski soket.
// Vraca INVALID_SOCKET u slucaju greske.
SOCKET CreateListeningSocket();

// Prihvata i obradjuje lokalne klijente.
// listenSocket - serverski soket.
// manager - upravljac redovima.
// stopEvent - signal za zaustavljanje servera.
void RunClientServer(
    SOCKET listenSocket,
    QueueManager* manager,
    HANDLE stopEvent
);
