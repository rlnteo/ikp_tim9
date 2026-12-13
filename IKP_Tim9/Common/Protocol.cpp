#include "Protocol.h"
#include "SocketUtils.h"
#include <string.h>

// Provjera tipa poruke
bool IsValidMessageType(uint32_t type)
{
    return type >= MSG_ATTACH &&
        type <= MSG_PROCESS_ACK_ERROR;
}

// Osnovna validacija zaglavlja
bool ValidateHeader(const ProtocolHeader* header)
{
    if (header == nullptr)
        return false;

    if (!IsValidMessageType(header->type))
        return false;

    if (header->payloadSize > PROTOCOL_MAX_PAYLOAD)
        return false;

    // Naziv mora imati zavrsnu nulu
    if (memchr(
        header->queueName,
        '\0',
        PROTOCOL_QUEUE_NAME_SIZE
    ) == nullptr)
    {
        return false;
    }

    // HELLO i QUEUE_LIST nisu vezani za jedan red
    if (header->type != MSG_HELLO &&
        header->type != MSG_QUEUE_LIST &&
        header->queueName[0] == '\0')
    {
        return false;
    }

    return true;
}

// Pretvaranje zaglavlja u mrezni format
bool SerializeHeader(
    const ProtocolHeader* header,
    unsigned char* buffer
)
{
    if (buffer == nullptr || !ValidateHeader(header))
        return false;

    uint32_t type = htonl(header->type);

    uint32_t sequence =
        htonl(header->sequenceNumber);

    uint32_t size = htonl(header->payloadSize);

    memcpy(buffer, &type, 4);

    memcpy(buffer + 4, &sequence, 4);

    memcpy(buffer + 8, &size, 4);

    memset(buffer + 12, 0, PROTOCOL_QUEUE_NAME_SIZE);

    size_t nameLength = strnlen_s(
        header->queueName,
        PROTOCOL_QUEUE_NAME_SIZE
    );

    memcpy(buffer + 12, header->queueName, nameLength);

    return true;
}

// Pretvaranje mreznog formata u strukturu
bool DeserializeHeader(
    const unsigned char* buffer,
    ProtocolHeader* header
)
{
    if (buffer == nullptr || header == nullptr)
        return false;

    uint32_t type;
    uint32_t sequence;
    uint32_t size;

    memcpy(&type, buffer, 4);

    memcpy(&sequence, buffer + 4, 4);

    memcpy(&size, buffer + 8, 4);

    ProtocolHeader decoded = {};

    decoded.type = ntohl(type);

    decoded.sequenceNumber = ntohl(sequence);

    decoded.payloadSize = ntohl(size);

    memcpy(
        decoded.queueName,
        buffer + 12,
        PROTOCOL_QUEUE_NAME_SIZE
    );

    if (!ValidateHeader(&decoded))
        return false;

    *header = decoded;

    return true;
}