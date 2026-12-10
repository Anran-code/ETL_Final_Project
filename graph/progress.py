"""Best-effort progress reporting must never abort a database import."""
import json
import time
from datetime import datetime, timezone
from pathlib import Path


def write_progress(path: Path, event: dict) -> bool:
    pending = path.with_suffix('.tmp')
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        pending.write_text(json.dumps(event, ensure_ascii=False, indent=2), encoding='utf-8')
        for attempt in range(3):
            try:
                pending.replace(path)
                return True
            except PermissionError:
                if attempt == 2:
                    raise
                time.sleep(0.05 * (attempt + 1))
    except OSError as exc:
        # Windows readers can temporarily prevent rename. A stale progress file
        # is preferable to failing a successfully committed database batch.
        try:
            with path.with_suffix('.warnings.log').open('a', encoding='utf-8') as log:
                log.write(json.dumps({'updated_at': datetime.now(timezone.utc).isoformat(),
                                      'phase': event.get('phase'), 'error': str(exc)},
                                     ensure_ascii=False) + '\n')
        except OSError:
            pass
        return False
