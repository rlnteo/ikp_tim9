#include "../Common/SocketUtils.h"
#include <stdio.h>
#include <string.h>

#define PORT 5500
#define BUFFER_SIZE 100

bool RunServer()
{
    SOCKET listener = socket(
        AF_INET, SOCK_STREAM, IPPROTO_TCP
    );

    if (listener == INVALID_SOCKET)
        return false;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(PORT);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(listener, (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(listener);
        return false;
    }

    if (listen(listener, SOMAXCONN) == SOCKET_ERROR)
    {
        closesocket(listener);
        return false;
    }

    printf("Server waiting on port %d...\n", PORT);

    SOCKET client = accept(listener, nullptr, nullptr);

    if (client == INVALID_SOCKET)
    {
        closesocket(listener);
        return false;
    }

    printf("Client connected!\n");

    char buffer[BUFFER_SIZE];

    bool success = recvAll(
        client, buffer, BUFFER_SIZE
    );

    if (success)
    {
        for (int i = 0; i < BUFFER_SIZE; i++)
        {
            if (buffer[i] != 'A')
            {
                success = false;
                break;
            }
        }
    }

    if (success)
    {
        printf("Received 100 correct bytes!\n");

        success = sendAll(client, "OK", 2);
    }

    closesocket(client);
    closesocket(listener);

    return success;
}

bool RunClient()
{
    SOCKET client = socket(
        AF_INET, SOCK_STREAM, IPPROTO_TCP
    );

    if (client == INVALID_SOCKET)
        return false;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(PORT);

    inet_pton(
        AF_INET,
        "127.0.0.1",
        &address.sin_addr
    );

    if (connect(client, (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(client);
        return false;
    }

    printf("Connected to server!\n");

    char buffer[BUFFER_SIZE];

    memset(buffer, 'A', BUFFER_SIZE);

    bool success = sendAll(
        client, buffer, BUFFER_SIZE
    );

    if (success)
    {
        printf("Sent 100 bytes!\n");

        char response[2];

        success = recvAll(client, response, 2);

        if (success)
        {
            success = memcmp(response, "OK", 2) == 0;

            if (success)
                printf("Server response: OK\n");
        }
    }

    closesocket(client);

    return success;
}

int main()
{
    if (!InitializeSockets())
    {
        printf("WinSock initialization failed!\n");
        return 1;
    }

    int choice = 0;

    printf("1 - Server\n");
    printf("2 - Client\n");
    printf("Choose: ");

    if (scanf_s("%d", &choice) != 1)
    {
        CleanupSockets();
        return 1;
    }

    bool success = false;

    if (choice == 1)
        success = RunServer();
    else if (choice == 2)
        success = RunClient();

    CleanupSockets();

    if (success)
        printf("\nTEST PASSED!\n");
    else
        printf("\nTEST FAILED!\n");

    return success ? 0 : 1;
}