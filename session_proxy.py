import argparse
from dataclasses import dataclass
import shlex

NAMES = ('S1', 'S2', 'S3')


def merge(a, b):
    return [max(x, y) for x, y in zip(a, b)]


def covers(local, required):
    return all(x >= y for x, y in zip(local, required))


@dataclass(frozen=True)
class Write:
    origin: int
    vector: tuple
    key: str
    value: str

    @property
    def uid(self):
        return self.origin, self.vector[self.origin]

    @property
    def order(self):
        return sum(self.vector), self.origin


class Replica:
    def __init__(self, index):
        self.index = index
        self.name = NAMES[index]
        self.vector = [0, 0, 0]
        # Note: retains full write history in memory; large deployments use log snapshots/compaction.
        self.history = {}
        self.buffer = {}
        self.data = {}

    def receive(self, write):
        if write.uid in self.history:
            return
        self.buffer[write.uid] = write
        while True:
            ready = None
            for candidate in self.buffer.values():
                origin = candidate.origin
                if candidate.vector[origin] != self.vector[origin] + 1:
                    continue
                if all(candidate.vector[j] <= self.vector[j]
                       for j in range(3) if j != origin):
                    ready = candidate
                    break
            if ready is None:
                return
            self.buffer.pop(ready.uid)
            self.history[ready.uid] = ready
            self.vector[ready.origin] += 1
            previous = self.data.get(ready.key)
            # Concurrent writes use a deterministic winner, not arrival order.
            if previous is None or ready.order > previous.order:
                self.data[ready.key] = ready
            print(f'[{self.name}] APPLY {NAMES[ready.origin]}:{ready.uid[1]} '
                  f'{ready.key}={ready.value!r} | vector={self.vector}')

    def write(self, key, value):
        version = self.vector.copy()
        version[self.index] += 1
        write = Write(self.index, tuple(version), key, value)
        self.receive(write)
        return write

    def read(self, key):
        write = self.data.get(key)
        return None if write is None else write.value


class Cluster:
    def __init__(self, delay):
        self.replicas = {name: Replica(i) for i, name in enumerate(NAMES)}
        self.delay = delay
        self.now = 0
        self.pending = []

    def write(self, server, key, value):
        write = self.replicas[server].write(key, value)
        for name in NAMES:
            if name != server:
                self.pending.append((self.now + self.delay, name, write))
        return write

    def tick(self, count):
        if count < 0:
            raise ValueError('tick count must be nonnegative')
        self.now += count
        print(f'[NETWORK] time={self.now}; delivering due updates')
        remaining = []
        for due, name, write in self.pending:
            if due <= self.now:
                self.replicas[name].receive(write)
            else:
                remaining.append((due, name, write))
        self.pending = remaining

    def fetch(self, target, required):
        missing = {}
        for peer in self.replicas.values():
            for uid, write in peer.history.items():
                if target.vector[write.origin] < uid[1] <= required[write.origin]:
                    missing[uid] = peer.name, write
        for peer_name, write in sorted(missing.values(), key=lambda item: item[1].order):
            print(f'[PROXY] FETCH {NAMES[write.origin]}:{write.uid[1]} '
                  f'from {peer_name} -> {target.name}')
            target.receive(write)
        if not covers(target.vector, required):
            raise RuntimeError('Missing history unavailable; request remains blocked')


class SessionProxy:
    def __init__(self, cluster):
        self.cluster = cluster
        self.sessions = {}

    def session(self, client):
        return self.sessions.setdefault(client, {
            'V_read': [0, 0, 0], 'V_write': [0, 0, 0]
        })

    def ensure(self, target, required):
        if not covers(target.vector, required):
            print(f'[PROXY] BLOCKED {target.name}: local={target.vector}, need={required}')
            self.cluster.fetch(target, required)

    def write(self, client, server, key, value):
        session = self.session(client)
        target = self.cluster.replicas[server]
        # Preserve this client's previous writes before accepting its next write.
        self.ensure(target, session['V_write'])
        write = self.cluster.write(server, key, value)
        session['V_write'] = merge(session['V_write'], write.vector)
        print(f'[PROXY] WRITE ACK client={client} via {server} '
              f'| V_write={session["V_write"]}')

    def read(self, client, server, key):
        session = self.session(client)
        target = self.cluster.replicas[server]
        required = merge(session['V_read'], session['V_write'])
        self.ensure(target, required)
        value = target.read(key)
        session['V_read'] = merge(session['V_read'], target.vector)
        print(f'[PROXY] READ client={client} via {server}: {key}={value!r} '
              f'| vector={target.vector} | V_read={session["V_read"]}')
        return value


HELP = '''Commands:
  write CLIENT SERVER KEY VALUE
  read CLIENT SERVER KEY
  raw SERVER KEY
  session CLIENT
  status
  tick COUNT
  help
  quit
Servers: S1, S2, S3. Quote values containing spaces.
Only tick advances simulated background replication time.'''


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--delay', type=int, default=5)
    args = parser.parse_args()
    if args.delay < 1:
        parser.error('--delay must be at least 1 tick')
    cluster = Cluster(args.delay)
    proxy = SessionProxy(cluster)
    print(HELP)
    while True:
        try:
            parts = shlex.split(input('proxy> '))
            if not parts:
                continue
            command = parts[0]
            if command == 'quit' and len(parts) == 1:
                break
            if command == 'write' and len(parts) == 5:
                proxy.write(*parts[1:])
            elif command == 'read' and len(parts) == 4:
                proxy.read(*parts[1:])
            elif command == 'raw' and len(parts) == 3:
                target = cluster.replicas[parts[1]]
                print(f'[RAW] {target.name}: {parts[2]}={target.read(parts[2])!r} '
                      f'| vector={target.vector}; bypassed proxy')
            elif command == 'session' and len(parts) == 2:
                print(parts[1], proxy.session(parts[1]))
            elif command == 'tick' and len(parts) == 2:
                cluster.tick(int(parts[1]))
            elif command == 'status' and len(parts) == 1:
                for replica in cluster.replicas.values():
                    values = {key: write.value for key, write in replica.data.items()}
                    print(f'{replica.name}: vector={replica.vector}, data={values}, '
                          f'buffered={len(replica.buffer)}')
                print(f'time={cluster.now}, pending messages={len(cluster.pending)}')
            elif command == 'help' and len(parts) == 1:
                print(HELP)
            else:
                print('Invalid command. Type help.')
        except (ValueError, KeyError, RuntimeError) as error:
            print(f'ERROR: {error}')
        except (EOFError, KeyboardInterrupt):
            break


if __name__ == '__main__':
    main()
