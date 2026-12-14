#pragma once

#include "SocketUtils.h"
#include "Protocol.h"

// Serijalizuje i salje zaglavlje kroz soket.
// Vraca true ako je slanje uspjesno.
bool SendHeader(
    SOCKET socket,
    const ProtocolHeader* header
);

// Prima i deserijalizuje zaglavlje.
// Vraca true ako je prijem uspjesan.
bool ReceiveHeader(
    SOCKET socket,
    ProtocolHeader* header
);

// Salje kompletan paket: zaglavlje i sadrzaj.
// payload moze biti nullptr ako je velicina nula.
bool SendPacket(
    SOCKET socket,
    const ProtocolHeader* header,
    const void* payload
);

// Prima sadrzaj paketa u odredisni bafer.
// bufferCapacity predstavlja kapacitet bafera.
// Vraca true ako je prijem uspjesan.
bool ReceivePayload(
    SOCKET socket,
    const ProtocolHeader* header,
    void* buffer,
    size_t bufferCapacity
);