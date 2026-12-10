#pragma once

#include "SocketUtils.h"
#include "Protocol.h"

bool SendHeader(
    SOCKET socket,
    const ProtocolHeader* header
);

bool ReceiveHeader(
    SOCKET socket,
    ProtocolHeader* header
);

bool SendPacket(
    SOCKET socket,
    const ProtocolHeader* header,
    const void* payload
);

bool ReceivePayload(
    SOCKET socket,
    const ProtocolHeader* header,
    void* buffer,
    size_t bufferCapacity
);