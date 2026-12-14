
#include "PeerReciever.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

DWORD WINAPI PeerReceiverThread(
    LPVOID parameter)
{
    PeerContext* context =
        (PeerContext*)parameter;

    if (context == nullptr ||
        context->manager == nullptr ||
        context->socket == INVALID_SOCKET ||
        context->sendEvent == nullptr)
    {
        return 1;
    }

    char* buffer = (char*)malloc(
        PROTOCOL_MAX_PAYLOAD
    );

    if (buffer == nullptr)
    {
        InterlockedExchange(
            &context->running, 0);

        SetEvent(context->sendEvent);

        shutdown(context->socket, SD_BOTH);

        return 1;
    }

    while (InterlockedCompareExchange(
        &context->running, 0, 0) != 0)
    {
        ProtocolHeader header = {};

        if (!ReceiveHeader(
            context->socket,
            &header))
        {
            break;
        }

        // Azuriranje spiska redova

        if (header.type == MSG_QUEUE_LIST)
        {
            if (header.sequenceNumber != 0)
                break;

            if (header.payloadSize == 0)
            {
                printf(
                    "Updated queue list received. Total queues: %zu\n",
                    CollectQueues(
                        context->manager,
                        nullptr,
                        0)
                );

                continue;
            }

            if (header.payloadSize != QUEUE_NAME_SIZE)
                break;

            char queueName[QUEUE_NAME_SIZE] = {};

            if (!ReceivePayload(
                context->socket,
                &header,
                queueName,
                sizeof(queueName)))
            {
                break;
            }

            if (!IsValidQueueName(queueName))
                break;

            MessageQueue* queue =
                GetExistingQueue(
                    context->manager,
                    queueName
                );

            if (queue == nullptr)
            {
                queue = GetOrCreateQueue(
                    context->manager,
                    queueName
                );

                if (queue == nullptr)
                    break;

                printf(
                    "New peer queue synchronized: %s\n",
                    queueName
                );
            }

            continue;
        }

        // DATA paket

        if (header.type == MSG_DATA)
        {
            if (header.payloadSize == 0)
                break;

            if (!ReceivePayload(
                context->socket,
                &header,
                buffer,
                PROTOCOL_MAX_PAYLOAD))
            {
                break;
            }

            MessageQueue* queue =
                GetOrCreateQueue(
                    context->manager,
                    header.queueName
                );

            if (queue == nullptr)
                break;

            QueueReceiveResult result =
                StoreIncomingMessage(
                    queue,
                    header.sequenceNumber,
                    buffer,
                    header.payloadSize
                );

            if (result == QUEUE_RECEIVE_SUCCESS)
            {
                printf(
                    "Peer DATA received: queue=%s, seq=%u, size=%u\n",
                    header.queueName,
                    header.sequenceNumber,
                    header.payloadSize
                );
            }
            else if (result == QUEUE_RECEIVE_DUPLICATE)
            {
                printf(
                    "Duplicate DATA: queue=%s, seq=%u\n",
                    header.queueName,
                    header.sequenceNumber
                );
            }
            else
            {
                printf(
                    "Peer DATA rejected: error=%d\n",
                    (int)result
                );

                break;
            }

            SetEvent(context->sendEvent);
        }

        // ACK paket

        else if (header.type == MSG_ACK)
        {
            if (header.payloadSize != 0 ||
                header.sequenceNumber == 0)
            {
                break;
            }

            MessageQueue* queue =
                GetExistingQueue(
                    context->manager,
                    header.queueName
                );

            if (queue == nullptr)
                break;

            bool acknowledged =
                AcknowledgeOutgoingMessages(
                    queue,
                    header.sequenceNumber
                );

            if (!acknowledged)
            {
                printf(
                    "Invalid ACK: queue=%s, seq=%u\n",
                    header.queueName,
                    header.sequenceNumber
                );

                break;
            }

            printf(
                "Peer ACK received: queue=%s, seq=%u\n",
                header.queueName,
                header.sequenceNumber
            );

            SetEvent(context->sendEvent);
        }
        else
        {
            printf("Unexpected peer packet.\n");

            break;
        }
    }

    InterlockedExchange(
        &context->running, 0);

    SetEvent(context->sendEvent);

    shutdown(context->socket, SD_BOTH);

    free(buffer);

    return 0;
}