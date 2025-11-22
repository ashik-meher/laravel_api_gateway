<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Junges\Kafka\Facades\Kafka;
use App\Handlers\InventoryUpdateHandler;

class ConsumeInventoryUpdates extends Command
{
    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $signature = 'kafka:consume-inventory';
    protected $description = 'Listen for inventory_updates from Kafka and process them.';

    /**
     * The console command description.
     *
     * @var string
     */

    /**
     * Execute the console command.
     */
    public function handle()
    {
        $this->info('Starting Kafka Consumer for inventory_updates...');

        // The build process configures the consumer
        Kafka::consumer()
            // 1. Subscribe to your specific topic
            ->subscribe(['inventory_updates'])
            // 2. Assign the Handler class to process messages
            ->withHandler(new InventoryUpdateHandler())
            // 3. Define the group ID from the .env file
            ->withConsumerGroupId(env('KAFKA_CONSUMER_GROUP_ID'))
            // 4. Build and start the process
            ->build()
            ->consume();

        return self::SUCCESS;
    }
}
