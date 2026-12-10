import json
import sys
from typing import Optional, TextIO


def write_json_event(output_stream: Optional[TextIO] = None, **event):
    output_stream = output_stream or sys.stdout
    output_stream.write(json.dumps(event) + "\n")
    output_stream.flush()


class JsonPhaseProgress:
    def __init__(self, output_stream: Optional[TextIO] = None):
        self.output_stream = output_stream or sys.stdout
        self._phase = None
        self._total = 0
        self._current = 0

    def start(self, phase: str, total: int):
        self._phase = phase
        self._total = total
        self._current = 0
        write_json_event(self.output_stream, type="phase_start", phase=phase, total=total)

    def advance(self, item: Optional[str]):
        self._current += 1
        percent = min(int(self._current / self._total * 100), 100) if self._total > 0 else 100
        write_json_event(
            self.output_stream,
            type="progress",
            phase=self._phase,
            current=self._current,
            total=self._total,
            percent=percent,
            item=item,
        )

    def finish(self):
        if self._phase is None:
            return
        write_json_event(self.output_stream, type="phase_end", phase=self._phase)
        self._phase = None
