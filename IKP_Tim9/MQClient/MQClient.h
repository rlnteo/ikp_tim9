#pragma once

#include <stdint.h>
#include "../Common/SocketUtils.h"

constexpr unsigned short LOCAL_SERVICE_PORT = 5600;

bool Connect(char* queueName);

void Disconnect();

bool SendMessage(
    const void* data,
    uint32_t size
);