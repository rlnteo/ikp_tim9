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

        // Obrada DATA paketa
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

            // Formiranje kumulativnog ACK-a
            ProtocolHeader ack = {};

            ack.type = MSG_ACK;

            ack.sequenceNumber =
                GetLastReceivedSequence(queue);

            ack.payloadSize = 0;

            strcpy_s(
                ack.queueName,
                header.queueName
            );

            if (!SendPeerPacket(
                context,
                &ack,
                nullptr))
            {
                break;
            }

            printf(
                "Peer ACK sent: queue=%s, seq=%u\n",
                ack.queueName,
                ack.sequenceNumber
            );
        }

        // Obrada ACK paketa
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

            EnterCriticalSection(
                &context->socketSendLock
            );

            bool acknowledged =
                AcknowledgeOutgoingMessages(
                    queue,
                    header.sequenceNumber
                );

            LeaveCriticalSection(
                &context->socketSendLock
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