#include "../MQClient/MQClient.h"
#include <stdio.h>
#include <string.h>

int main()
{
    char queueName[32] = {};

    printf("Enter queue name: ");

    if (scanf_s(
        "%31s",
        queueName,
        (unsigned int)sizeof(queueName)) != 1)
    {
        return 1;
    }

    getchar();

    if (!Connect(queueName))
    {
        printf("Connection failed.\n");
        return 1;
    }

    printf("Connected to queue: %s\n", queueName);

    char message[1024] = {};
    static char receiveBuffer[100 * 1024 + 1];

    while (true)
    {
        printf("\n1 - Send message\n");
        printf("2 - Receive message\n");
        printf("3 - Exit\n");
        printf("Choose option: ");

        char option[32] = {};

        if (fgets(option, sizeof(option), stdin) == nullptr)
            break;

        if (strcmp(option, "1\n") == 0)
        {
            printf("Enter message: ");

            if (fgets(message, sizeof(message), stdin) == nullptr)
                break;

            message[strcspn(message, "\r\n")] = '\0';

            uint32_t size = (uint32_t)strlen(message);

            if (SendMessage(message, size))
                printf("Message sent successfully.\n");
            else
                printf("Message sending failed.\n");
        }
        else if (strcmp(option, "2\n") == 0)
        {
            uint32_t size = 0;

            if (ReceiveMessage(
                receiveBuffer,
                sizeof(receiveBuffer) - 1,
                &size))
            {
                receiveBuffer[size] = '\0';

                printf(
                    "Received message: %s\n",
                    receiveBuffer
                );
            }
            else
            {
                printf("No message available or receive failed.\n");
            }
        }
        else if (strcmp(option, "3\n") == 0)
        {
            break;
        }
        else
        {
            printf("Invalid option.\n");
        }
    }

    Disconnect();

    printf("Disconnected.\n");

    return 0;
}