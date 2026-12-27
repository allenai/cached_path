"""Command-line entry point for resolving cached resources."""

from __future__ import annotations

from pathlib import Path

import click

from . import cached_path


@click.command(name="cached-path")
@click.argument("resources", nargs=-1, required=True)
@click.option(
    "-d",
    "--cache-dir",
    type=click.Path(file_okay=False, path_type=Path),
    help="Custom cache directory.",
)
@click.option("-x", "--extract-archive", is_flag=True, help="Extract supported archives.")
@click.option("-f", "--force-extract", is_flag=True, help="Force re-extraction of an archive.")
@click.option("-q", "--quiet", is_flag=True, help="Suppress download progress.")
def main(
    resources: tuple[str, ...],
    cache_dir: Path | None,
    extract_archive: bool,
    force_extract: bool,
    quiet: bool,
) -> None:
    """Resolve resource paths or URLs and print each resulting local path."""
    if force_extract and not extract_archive:
        raise click.UsageError("--force-extract requires --extract-archive.")

    for resource in resources:
        try:
            path = cached_path(
                resource,
                cache_dir=cache_dir,
                extract_archive=extract_archive,
                force_extract=force_extract,
                quiet=quiet,
            )
        except (OSError, ValueError) as error:
            raise click.ClickException(str(error)) from error
        click.echo(str(path))


if __name__ == "__main__":
    main()
