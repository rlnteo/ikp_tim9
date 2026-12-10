#include "ProtocolIO.h"

bool SendHeader(
    SOCKET socket,
    const ProtocolHeader* header
)
{
    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    if (!SerializeHeader(header, buffer))
        return false;

    return sendAll(
        socket,
        buffer,
        static_cast<int>(PROTOCOL_HEADER_SIZE)
    );
}

bool ReceiveHeader(
    SOCKET socket,
    ProtocolHeader* header
)
{
    if (header == nullptr)
        return false;

    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    if (!recvAll(
        socket,
        buffer,
        static_cast<int>(PROTOCOL_HEADER_SIZE)
    ))
    {
        return false;
    }

    return DeserializeHeader(buffer, header);
}

bool SendPacket(
    SOCKET socket,
    const ProtocolHeader* header,
    const void* payload
)
{
    if (!ValidateHeader(header))
        return false;

    if (header->payloadSize > 0 &&
        payload == nullptr)
    {
        return false;
    }

    if (!SendHeader(socket, header))
        return false;

    if (header->payloadSize == 0)
        return true;

    return sendAll(
        socket,
        payload,
        static_cast<int>(header->payloadSize)
    );
}

bool ReceivePayload(
    SOCKET socket,
    const ProtocolHeader* header,
    void* buffer,
    size_t bufferCapacity
)
{
    if (!ValidateHeader(header))
        return false;

    if (header->payloadSize == 0)
        return true;

    if (buffer == nullptr ||
        bufferCapacity < header->payloadSize)
    {
        return false;
    }

    return recvAll(
        socket,
        buffer,
        static_cast<int>(header->payloadSize)
    );
}