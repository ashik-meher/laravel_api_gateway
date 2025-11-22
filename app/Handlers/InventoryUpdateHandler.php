<?php

namespace App\Handlers;

use Junges\Kafka\Message\ConsumedMessage;
use Illuminate\Support\Facades\Log;

class InventoryUpdateHandler
{
    /**
     * Create a new class instance.
     */
    public function __construct()
    {
        //
    }

    public function __invoke(ConsumedMessage $message): void
    {
        // 1. Get the message data (The content you typed in the producer console)
        $payload = json_decode($message->getBody(), true);
        $key = $message->getKey();

        // 2. Log the event for visibility
        Log::info('Kafka Message Received', [
            'topic' => $message->getTopicName(),
            'key' => $key,
            'partition' => $message->getPartition(),
            'data' => $payload,
        ]);

        // 3. **INVENTORY BUSINESS LOGIC GOES HERE**
        // Example: Update the database based on the message content
        // if ($key === 'product_abc') {
        //     // Logic to decrement stock for Product ABC
        //     // Stock::where('product_id', $key)->decrement('quantity', $payload['change']);
        // }

        // 4. Important: Kafka automatically commits the offset (marks the message as processed)
        // if KAFKA_AUTO_COMMIT is true in your config (which is the default).
    }
}
