import { fileURLToPath } from 'node:url';
import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';

const PROTO_PATH = fileURLToPath(new URL('../proto/cluster.proto', import.meta.url));

const definition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: false, // campos snake_case do .proto viram camelCase no JS (sender_id -> senderId)
  longs: Number,
  enums: String,
  defaults: true,
  oneofs: true,
});

export const proto = grpc.loadPackageDefinition(definition).agilhas;
export { grpc };

// Reconexão rápida: por padrão o gRPC espera até 120 s entre tentativas de reconexão,
// o que atrasaria muito a percepção de que um nó voltou.
const CHANNEL_OPTIONS = {
  'grpc.initial_reconnect_backoff_ms': 300,
  'grpc.max_reconnect_backoff_ms': 1000,
};

export function createClient(address) {
  return new proto.ClusterNode(address, grpc.credentials.createInsecure(), CHANNEL_OPTIONS);
}

// Chamada unária com prazo (deadline). Se o outro nó não responder a tempo, a Promise é
// rejeitada (DEADLINE_EXCEEDED/UNAVAILABLE) e quem chamou trata como falha de comunicação.
// waitForReady (uma opção do Metadata no grpc-js) faz a chamada esperar o canal reconectar,
// até o prazo, em vez de falhar na hora; sem isso, um nó que acabou de subir parece morto.
export function unary(client, method, request, timeoutMs) {
  const metadata = new grpc.Metadata({ waitForReady: true });
  return new Promise((resolve, reject) => {
    client[method](request, metadata, { deadline: Date.now() + timeoutMs }, (err, reply) =>
      err ? reject(err) : resolve(reply),
    );
  });
}

export function startServer(port, implementation, host = '0.0.0.0') {
  const server = new grpc.Server();
  server.addService(proto.ClusterNode.service, implementation);
  return new Promise((resolve, reject) => {
    server.bindAsync(`${host}:${port}`, grpc.ServerCredentials.createInsecure(), (err) =>
      err ? reject(err) : resolve(server),
    );
  });
}
