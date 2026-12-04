from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from reservations import Pool, acquire, handler


@contextmanager
def serve(application):
    with ThreadingHTTPServer(('127.0.0.1', 0), application) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            worker.join()


def exercise(root):
    paths = [root / name for name in ('compute.db', 'network.db', 'storage.db')]
    compute, network, storage = [Pool(path, 1) for path in paths]
    storage.reserve('existing')
    with serve(handler(compute)) as a, serve(handler(network)) as b, serve(handler(storage)) as c:
        participants = [('compute', a), ('network', b), ('storage', c)]
        failed = acquire('job-a', participants)
        assert compute.tickets() == network.tickets() == ()
        assert storage.tickets() == ('existing',)
        storage.release('existing')
        ready = acquire('job-b', participants)
    return failed, ready, tuple(Pool(path, 1).tickets() for path in paths)


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        failed, ready, holds = exercise(Path(temp))
        assert failed.state == 'compensated' and ready.state == 'committed'
        assert failed.actions[-2:] == (('network', 'release', 204), ('compute', 'release', 204))
        assert holds == (('job-b',),) * 3
        print('last_pool=409 released=network,compute retry_capacity=available committed=job-b')
