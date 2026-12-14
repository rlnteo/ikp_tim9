#pragma once

#include "../Common/SocketUtils.h"
#include "../Common/Protocol.h"
#include "QueueManager.h"

// Port i interval ponovnog povezivanja servisa.
constexpr unsigned short PEER_PORT = 5601;
constexpr DWORD PEER_RECONNECT_DELAY = 2000;

// Zajednicki kontekst aktivne peer konekcije.
struct PeerContext
{
    SOCKET socket;
    QueueManager* manager;
    volatile LONG running;
    HANDLE sendEvent;

    // Sinhronizuje slanje paketa kroz soket.
    CRITICAL_SECTION socketSendLock;
};

// Kontekst niti za ponovno povezivanje.
struct PeerReconnectContext
{
    QueueManager* manager;
    int mode;
    char ipAddress[64];
    volatile LONG running;

    HANDLE stopEvent;
};

// Kreira soket za prihvatanje peer konekcije.
// Vraca INVALID_SOCKET u slucaju greske.
SOCKET CreatePeerListener(
    unsigned short port
);

// Prihvata konekciju udaljenog servisa.
SOCKET AcceptPeerConnection(
    SOCKET listener
);

// Uspostavlja konekciju sa udaljenim servisom.
// ipAddress i port odredjuju odredisni servis.
SOCKET ConnectToPeer(
    const char* ipAddress,
    unsigned short port
);

// Pokrece i ceka zavrsetak komunikacionih niti.
// parameter pokazuje na PeerContext.
DWORD WINAPI PeerCommunicationThread(
    LPVOID parameter
);

// Uspostavlja i obnavlja prekinute konekcije.
// parameter pokazuje na PeerReconnectContext.
DWORD WINAPI PeerReconnectThread(
    LPVOID parameter
);

// Sinhronizovano salje paket udaljenom servisu.
// Vraca true ako je slanje uspjesno.
bool SendPeerPacket(
    PeerContext* context,
    const ProtocolHeader* header,
    const void* payload
);