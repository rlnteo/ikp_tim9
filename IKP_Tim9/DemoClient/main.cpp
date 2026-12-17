
#include "../MQClient/MQClient.h"
#include <stdio.h>
#include <string.h>
#ifdef _DEBUG
#include <crtdbg.h>
#endif

int main()
{
#ifdef _DEBUG
    _CrtSetDbgFlag(_CRTDBG_ALLOC_MEM_DF |
        _CRTDBG_LEAK_CHECK_DF);

    _CrtSetReportMode(_CRT_WARN, _CRTDBG_MODE_FILE);
    _CrtSetReportFile(_CRT_WARN, _CRTDBG_FILE_STDERR);
#endif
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
        printf("2 - Receive and acknowledge message\n");
        printf("3 - Exit\n");
        printf("4 - Receive without acknowledgment\n");
        printf("5 - Acknowledge pending message\n");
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
        else if (
            strcmp(option, "2\n") == 0 ||
            strcmp(option, "4\n") == 0)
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

                if (strcmp(option, "2\n") == 0)
                {
                    if (AcknowledgeMessage())
                    {
                        printf("Message acknowledged.\n");
                    }
                    else
                    {
                        printf("Acknowledgment failed.\n");
                        break;
                    }
                }
                else
                {
                    printf("Message is NOT acknowledged.\n");
                }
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
        else if (strcmp(option, "5\n") == 0)
        {
            if (AcknowledgeMessage())
                printf("Message acknowledged.\n");
            else
                printf("No pending message or acknowledgment failed.\n");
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
