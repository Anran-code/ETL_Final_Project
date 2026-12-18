"""Keep benchmark reports separate from the Spark warehouse and experiment inputs."""
from pathlib import Path


def validate_report_output(output, warehouse, *inputs):
    root = Path(warehouse).resolve()
    destination = output.resolve()
    # A writer may replace the directory entry or follow its final symlink.
    if destination.is_relative_to(root) or output.parent.resolve().is_relative_to(root):
        raise ValueError("Write benchmark reports outside the Spark warehouse")
    protected = [path.resolve() for path in inputs if path is not None]
    if destination in protected:
        raise ValueError("Use a different output path from the input files")
    # resolve() follows symlinks and junctions but cannot identify hard links.
    # Only an existing multiply-linked file requires checking its aliases.
    if destination.is_file() and destination.stat().st_nlink > 1:
        if any(path.is_file() and path.samefile(destination) for path in protected):
            raise ValueError("Use a different output path from the input files")
        if any(path.is_file() and path.samefile(destination) for path in root.rglob("*")):
            raise ValueError("Write benchmark reports outside the Spark warehouse")
