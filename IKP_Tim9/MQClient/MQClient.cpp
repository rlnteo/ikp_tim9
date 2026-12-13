#include "MQClient.h"
#include "../Common/ProtocolIO.h"
#include <string.h>

static SOCKET clientSocket = INVALID_SOCKET;

static bool socketsInitialized = false;

static char connectedQueue[
    PROTOCOL_QUEUE_NAME_SIZE
] = {};

    bool Connect(char* queueName)
    {
        if (clientSocket != INVALID_SOCKET)
            return false;

        if (queueName == nullptr)
            return false;

        size_t nameLength = strnlen_s(
            queueName,
            PROTOCOL_QUEUE_NAME_SIZE
        );

        if (nameLength == 0 ||
            nameLength >= PROTOCOL_QUEUE_NAME_SIZE)
        {
            return false;
        }

        if (!InitializeSockets())
            return false;

        socketsInitialized = true;

        clientSocket = socket(
            AF_INET,
            SOCK_STREAM,
            IPPROTO_TCP
        );

        if (clientSocket == INVALID_SOCKET)
        {
            Disconnect();
            return false;
        }

        sockaddr_in serverAddress = {};

        serverAddress.sin_family = AF_INET;

        serverAddress.sin_port =
            htons(LOCAL_SERVICE_PORT);

        serverAddress.sin_addr.s_addr =
            htonl(INADDR_LOOPBACK);

        if (connect(
            clientSocket,
            (sockaddr*)&serverAddress,
            sizeof(serverAddress)
        ) == SOCKET_ERROR)
        {
            Disconnect();
            return false;
        }

        ProtocolHeader request = {};

        request.type = MSG_ATTACH;
        request.sequenceNumber = 0;
        request.payloadSize = 0;

        strcpy_s(request.queueName, queueName);

        if (!SendPacket(
            clientSocket,
            &request,
            nullptr))
        {
            Disconnect();
            return false;
        }

        ProtocolHeader response = {};

        if (!ReceiveHeader(
            clientSocket,
            &response))
        {
            Disconnect();
            return false;
        }

        if (response.type != MSG_ATTACH_OK ||
            response.payloadSize != 0 ||
            response.sequenceNumber != 0 ||
            strcmp(response.queueName, queueName) != 0)
        {
            Disconnect();
            return false;
        }

        strcpy_s(connectedQueue, queueName);

        return true;
    }

    void Disconnect()
    {
        if (clientSocket != INVALID_SOCKET)
        {
            shutdown(clientSocket, SD_BOTH);

            closesocket(clientSocket);

            clientSocket = INVALID_SOCKET;
        }

        memset(
            connectedQueue,
            0,
            sizeof(connectedQueue)
        );

        if (socketsInitialized)
        {
            CleanupSockets();

            socketsInitialized = false;
        }
    }

    bool SendMessage(
        const void* data,
        uint32_t size)
    {
        if (clientSocket == INVALID_SOCKET)
            return false;

        if (data == nullptr ||
            size == 0 ||
            size > PROTOCOL_MAX_PAYLOAD)
        {
            return false;
        }

        ProtocolHeader request = {};

        request.type = MSG_SEND;
        request.sequenceNumber = 0;
        request.payloadSize = size;

        strcpy_s(
            request.queueName,
            connectedQueue
        );

        if (!SendPacket(
            clientSocket,
            &request,
            data))
        {
            Disconnect();
            return false;
        }

        ProtocolHeader response = {};

        if (!ReceiveHeader(
            clientSocket,
            &response))
        {
            Disconnect();
            return false;
        }

        if (response.payloadSize != 0 ||
            strcmp(
                response.queueName,
                connectedQueue) != 0)
        {
            Disconnect();
            return false;
        }

        if (response.type == MSG_SEND_ERROR)
            return false;

        if (response.type != MSG_SEND_OK ||
            response.sequenceNumber == 0)
        {
            Disconnect();
            return false;
        }

        return true;
    }

    bool ReceiveMessage(
        void* buffer,
        uint32_t bufferCapacity,
        uint32_t* messageSize)
    {
        if (messageSize != nullptr)
            *messageSize = 0;

        if (clientSocket == INVALID_SOCKET ||
            buffer == nullptr ||
            bufferCapacity == 0 ||
            messageSize == nullptr)
        {
            return false;
        }

        ProtocolHeader request = {};

        request.type = MSG_RECEIVE;
        request.sequenceNumber = 0;
        request.payloadSize = 0;

        strcpy_s(
            request.queueName,
            connectedQueue
        );

        if (!SendPacket(
            clientSocket,
            &request,
            nullptr))
        {
            Disconnect();
            return false;
        }

        ProtocolHeader response = {};

        if (!ReceiveHeader(
            clientSocket,
            &response))
        {
            Disconnect();
            return false;
        }

        if (strcmp(
            response.queueName,
            connectedQueue) != 0)
        {
            Disconnect();
            return false;
        }

        if (response.type == MSG_RECEIVE_EMPTY &&
            response.payloadSize == 0 &&
            response.sequenceNumber == 0)
        {
            return false;
        }

        if (response.type != MSG_DELIVER ||
            response.sequenceNumber == 0 ||
            response.payloadSize == 0 ||
            response.payloadSize > bufferCapacity)
        {
            Disconnect();
            return false;
        }

        if (!ReceivePayload(
            clientSocket,
            &response,
            buffer,
            bufferCapacity))
        {
            Disconnect();
            return false;
        }

        ProtocolHeader ack = {};

        ack.type = MSG_PROCESS_ACK;

        ack.sequenceNumber =
            response.sequenceNumber;

        ack.payloadSize = 0;

        strcpy_s(
            ack.queueName,
            connectedQueue
        );

        if (!SendPacket(
            clientSocket,
            &ack,
            nullptr))
        {
            Disconnect();
            return false;
        }

        ProtocolHeader ackResponse = {};

        if (!ReceiveHeader(
            clientSocket,
            &ackResponse))
        {
            Disconnect();
            return false;
        }

        if (ackResponse.type != MSG_PROCESS_ACK_OK ||
            ackResponse.sequenceNumber !=
            response.sequenceNumber ||
            ackResponse.payloadSize != 0 ||
            strcmp(
                ackResponse.queueName,
                connectedQueue) != 0)
        {
            Disconnect();
            return false;
        }

        *messageSize = response.payloadSize;

        return true;
    }