import click


@click.group()
@click.version_option(package_name="efi-agent")
def cli_main():
    """Deliver AVefi records to the AVefi API."""
