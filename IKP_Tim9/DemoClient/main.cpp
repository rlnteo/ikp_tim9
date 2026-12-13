#include "../MQClient/MQClient.h"
#include <stdio.h>
#include <string.h>

int main()
{
    char queueName[32] = {};

    printf("=== MQ DEMO CLIENT ===\n");
    printf("Enter queue name: ");

    if (scanf_s("%31s", queueName,
        (unsigned int)sizeof(queueName)) != 1)
    {
        printf("Invalid input.\n");
        return 1;
    }

    if (!Connect(queueName))
    {
        printf("Connection failed!\n");
        return 1;
    }

    printf("Successfully attached to queue: %s\n",
        queueName);

    int c;

    while ((c = getchar()) != '\n' && c != EOF)
    {
    }

    char message[1024] = {};

    while (true)
    {
        printf("\nEnter message (exit to disconnect): ");

        if (fgets(message, sizeof(message), stdin) == nullptr)
            break;

        message[strcspn(message, "\n")] = '\0';

        if (strcmp(message, "exit") == 0)
            break;

        if (strlen(message) == 0)
        {
            printf("Message cannot be empty.\n");
            continue;
        }

        if (SendMessage(
            message,
            (uint32_t)strlen(message)))
        {
            printf("Message stored successfully!\n");
        }
        else
        {
            printf("Message sending failed!\n");
        }
    }

    Disconnect();

    printf("Disconnected successfully.\n");

    return 0;
}