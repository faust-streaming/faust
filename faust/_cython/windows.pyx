# cython: language_level=3
# cython: freethreading_compatible=True
from datetime import timedelta
from libc.math cimport rint
from faust.types import WindowT


cdef double want_seconds(object o, object default) except *:
    if o is None and default is not None:
        return default
    if isinstance(o, timedelta):
        return o.total_seconds()
    return o


cdef long long to_usecs(double seconds):
    # See _to_usecs in faust/windows.py.
    return <long long>rint(seconds * 1e6)


cdef class SlidingWindow:
    cdef public:
        double before
        double after
        double expires

    def __init__(self, object before, object after, object expires):
        self.before = want_seconds(before, None)
        self.after = want_seconds(after, None)
        self.expires = want_seconds(expires, 0.0)

    cpdef object ranges(self, double timestamp):
        return [
            (timestamp - self.before, timestamp + self.after),
        ]

    def stale(self, double timestamp, double latest_timestamp):
        if not self.expires:
            return False
        when_stale = latest_timestamp - self.expires
        return timestamp <= when_stale

    def current(self, double timestamp):
        """Get the latest window range for a given timestamp."""
        return timestamp - self.before, timestamp + self.after

    def delta(self, double timestamp, object d):
        return self.current(timestamp - want_seconds(d, 0.0))

    def earliest(self, float timestamp):
        return self.current(timestamp)



cdef class HoppingWindow:

    cdef public:
        double size
        double step
        double expires

    def __init__(self, object size, object step,
                 object expires = 0.0):
        self.size = want_seconds(size, None)
        self.step = want_seconds(step, None)
        self.expires = want_seconds(expires, 0.0)

    cpdef object ranges(self, double timestamp):
        cdef:
            double start
        usecs = self._start_initial_range(timestamp)
        r = []
        for usecs in range(usecs, to_usecs(timestamp) + 1, to_usecs(self.step)):
            start = usecs / 1e6
            end = start + self.size - 0.1
            r.append((start, end))
        return r

    cdef long long _start_initial_range(self, double timestamp):
        cdef:
            long long step
            long long closest_step
        step = to_usecs(self.step)
        closest_step = (to_usecs(timestamp) // step) * step
        return closest_step - to_usecs(self.size) + step

    def stale(self, double timestamp, double latest_timestamp):
        cdef:
            double ts
        if not self.expires:
            return False
        ts = latest_timestamp - self.expires
        initial_start = self._start_initial_range(ts)
        when_stale = self._current_start(ts, initial_start)
        return timestamp <= when_stale

    cpdef object current(self, double timestamp):
        initial_start = self._start_initial_range(timestamp)
        start = self._current_start(timestamp, initial_start)
        end = start + self.size - 0.1
        return (start, end)

    cdef double _current_start(self, double timestamp, long long start):
        cdef:
            long long step
            long long m
        step = to_usecs(self.step)
        m = (to_usecs(timestamp) - start) // step
        return (start + step * m) / 1e6

    cpdef delta(self, double timestamp, object d):
        return self.current(timestamp - want_seconds(d, None))

    cpdef object earliest(self, double timestamp):
        start = self._start_initial_range(timestamp) / 1e6
        end = start + self.size - 0.1
        return (start, end)
