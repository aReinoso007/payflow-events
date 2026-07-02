import { Module } from '@nestjs/common';
import { EventsBridgeConsumer } from './events-bridge.consumer';
import { EventsGateway } from './events.gateway';

@Module({
  providers: [EventsGateway, EventsBridgeConsumer],
})
export class EventsBridgeModule {}
