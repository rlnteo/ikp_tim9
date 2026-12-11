#include "../MQClient/MQClient.h"
#include <stdio.h>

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

    printf("Successfully attached to queue: %s\n", queueName);

    printf("Press ENTER to disconnect...\n");

    int c;

    while ((c = getchar()) != '\n' && c != EOF)
    {
    }

    getchar();

    Disconnect();

    printf("Disconnected successfully.\n");

    return 0;
}