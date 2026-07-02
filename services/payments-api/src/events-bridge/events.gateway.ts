import { Logger } from '@nestjs/common';
import {
  OnGatewayConnection,
  OnGatewayInit,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import { Server } from 'ws';
import { StreamedEvent } from './events.types';

@WebSocketGateway({ path: '/events', cors: { origin: '*' } })
export class EventsGateway implements OnGatewayInit, OnGatewayConnection {
  private readonly logger = new Logger(EventsGateway.name);

  @WebSocketServer()
  server!: Server;

  afterInit() {
    this.logger.log('WebSocket bridge ready at /events');
  }

  handleConnection() {
    this.logger.debug('Dashboard client connected');
  }

  broadcast(event: StreamedEvent) {
    if (!this.server) {
      return;
    }

    const payload = JSON.stringify(event);

    for (const client of this.server.clients) {
      if (client.readyState === client.OPEN) {
        client.send(payload);
      }
    }
  }
}
