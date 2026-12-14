
#include "ClientServer.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct ClientContext
{
    SOCKET socket;
    QueueManager* manager;
};

static DWORD WINAPI ClientThread(LPVOID parameter)
{
    ClientContext* context =
        (ClientContext*)parameter;

    SOCKET client = context->socket;
    QueueManager* manager = context->manager;

    free(context);

    MessageQueue* attachedQueue = nullptr;

    ProtocolHeader request = {};

    if (ReceiveHeader(client, &request) &&
        request.type == MSG_ATTACH &&
        request.payloadSize == 0 &&
        request.sequenceNumber == 0)
    {
        AttachResult result = AttachProcess(
            manager,
            request.queueName,
            &attachedQueue
        );

        ProtocolHeader response = {};

        response.type =
            result == ATTACH_SUCCESS
            ? MSG_ATTACH_OK
            : MSG_ATTACH_ERROR;

        response.sequenceNumber = 0;
        response.payloadSize = 0;

        strcpy_s(
            response.queueName,
            request.queueName
        );

        bool sent = SendPacket(
            client,
            &response,
            nullptr
        );

        if (sent && result == ATTACH_SUCCESS)
        {
            printf(
                "Process attached to queue: %s\n",
                attachedQueue->name
            );

            while (true)
            {
                ProtocolHeader nextRequest = {};

                if (!ReceiveHeader(
                    client,
                    &nextRequest))
                {
                    break;
                }

                if (strcmp(
                    nextRequest.queueName,
                    attachedQueue->name) != 0)
                {
                    break;
                }

                // Odvajanje procesa od reda

                if (nextRequest.type == MSG_DETACH)
                    break;

                // Zahtjev za prijem poruke

                if (nextRequest.type == MSG_RECEIVE)
                {
                    if (nextRequest.payloadSize != 0 ||
                        nextRequest.sequenceNumber != 0)
                    {
                        break;
                    }

                    char* buffer = (char*)malloc(
                        PROTOCOL_MAX_PAYLOAD
                    );

                    if (buffer == nullptr)
                        break;

                    uint32_t sequence = 0;
                    uint32_t size = 0;

                    bool found = CopyIncomingMessage(
                        attachedQueue,
                        &sequence,
                        buffer,
                        PROTOCOL_MAX_PAYLOAD,
                        &size
                    );

                    ProtocolHeader response = {};

                    response.type = found
                        ? MSG_DELIVER
                        : MSG_RECEIVE_EMPTY;

                    response.sequenceNumber = sequence;
                    response.payloadSize = size;

                    strcpy_s(
                        response.queueName,
                        attachedQueue->name
                    );

                    bool sent = SendPacket(
                        client,
                        &response,
                        found ? buffer : nullptr
                    );

                    free(buffer);

                    if (!sent)
                        break;

                    continue;
                }

                // Potvrda prijema od lokalnog procesa

                if (nextRequest.type == MSG_PROCESS_ACK)
                {
                    if (nextRequest.payloadSize != 0 ||
                        nextRequest.sequenceNumber == 0)
                    {
                        break;
                    }

                    bool acknowledged =
                        AcknowledgeIncomingMessage(
                            attachedQueue,
                            nextRequest.sequenceNumber
                        );

                    ProtocolHeader response = {};

                    response.type = acknowledged
                        ? MSG_PROCESS_ACK_OK
                        : MSG_PROCESS_ACK_ERROR;

                    response.sequenceNumber =
                        nextRequest.sequenceNumber;

                    response.payloadSize = 0;

                    strcpy_s(
                        response.queueName,
                        attachedQueue->name
                    );

                    if (acknowledged)
                    {
                        // Budi nit za slanje ACK-a
                        // prema drugom servisu.

                        if (manager->sendEvent != nullptr)
                        {
                            SetEvent(manager->sendEvent);
                        }

                        printf(
                            "Process ACK: queue=%s, seq=%u\n",
                            attachedQueue->name,
                            nextRequest.sequenceNumber
                        );
                    }

                    if (!SendPacket(
                        client,
                        &response,
                        nullptr))
                    {
                        break;
                    }

                    continue;
                }

                // Zahtjev za slanje poruke

                if (nextRequest.type != MSG_SEND ||
                    nextRequest.sequenceNumber != 0 ||
                    nextRequest.payloadSize == 0)
                {
                    break;
                }

                char* payload = (char*)malloc(
                    nextRequest.payloadSize
                );

                if (payload == nullptr)
                    break;

                if (!ReceivePayload(
                    client,
                    &nextRequest,
                    payload,
                    nextRequest.payloadSize))
                {
                    free(payload);

                    break;
                }

                uint32_t sequence = 0;

                QueueSendResult sendResult =
                    EnqueueOutgoingMessage(
                        attachedQueue,
                        payload,
                        nextRequest.payloadSize,
                        &sequence
                    );

                free(payload);

                ProtocolHeader sendResponse = {};

                sendResponse.type =
                    sendResult == QUEUE_SEND_SUCCESS
                    ? MSG_SEND_OK
                    : MSG_SEND_ERROR;

                sendResponse.sequenceNumber = sequence;
                sendResponse.payloadSize = 0;

                strcpy_s(
                    sendResponse.queueName,
                    attachedQueue->name
                );

                if (sendResult == QUEUE_SEND_SUCCESS)
                {
                    if (manager->sendEvent != nullptr)
                    {
                        SetEvent(manager->sendEvent);
                    }

                    printf(
                        "Message stored: queue=%s, seq=%u, size=%u\n",
                        attachedQueue->name,
                        sequence,
                        nextRequest.payloadSize
                    );
                }
                else
                {
                    printf(
                        "Message rejected: queue=%s, error=%d\n",
                        attachedQueue->name,
                        (int)sendResult
                    );
                }

                if (!SendPacket(
                    client,
                    &sendResponse,
                    nullptr))
                {
                    break;
                }
            }
        }
    }

    if (attachedQueue != nullptr)
    {
        printf(
            "Process detached from queue: %s\n",
            attachedQueue->name
        );

        DetachProcess(attachedQueue);
    }

    shutdown(client, SD_BOTH);

    closesocket(client);

    return 0;
}

SOCKET CreateListeningSocket()
{
    SOCKET listenSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (listenSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(SERVER_PORT);

    address.sin_addr.s_addr =
        htonl(INADDR_LOOPBACK);

    if (bind(
        listenSocket,
        (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(listenSocket);

        return INVALID_SOCKET;
    }

    if (listen(
        listenSocket,
        SOMAXCONN) == SOCKET_ERROR)
    {
        closesocket(listenSocket);

        return INVALID_SOCKET;
    }

    return listenSocket;
}

void RunClientServer(
    SOCKET listenSocket,
    QueueManager* manager)
{
    printf(
        "MQService listening on port %hu\n",
        SERVER_PORT
    );

    while (true)
    {
        SOCKET client = accept(
            listenSocket,
            nullptr,
            nullptr
        );

        if (client == INVALID_SOCKET)
            break;

        ClientContext* context =
            (ClientContext*)malloc(
                sizeof(ClientContext)
            );

        if (context == nullptr)
        {
            closesocket(client);

            continue;
        }

        context->socket = client;
        context->manager = manager;

        HANDLE thread = CreateThread(
            nullptr,
            0,
            ClientThread,
            context,
            0,
            nullptr
        );

        if (thread == nullptr)
        {
            free(context);

            closesocket(client);

            continue;
        }

        CloseHandle(thread);
    }
}