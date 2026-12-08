"""Local settings and optional terminal playground."""
import argparse
import getpass
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog='pydis')
    commands = parser.add_subparsers(dest='command', required=True)
    provider = commands.add_parser('provider').add_subparsers(dest='operation', required=True)
    provider.add_parser('set').add_argument('provider', choices=['openrouter'])
    model = commands.add_parser('model').add_subparsers(dest='operation', required=True)
    set_model = model.add_parser('set')
    set_model.add_argument('model')
    set_model.add_argument('--provider', choices=['openrouter'])
    start = commands.add_parser('start')
    start.add_argument('--harness', choices=['default'], default='default')
    start.add_argument('--provider', choices=['openrouter'])
    start.add_argument('--model')
    args = parser.parse_args(argv)
    try:
        from .config import Preferences
        preferences = Preferences()
        if args.command == 'provider':
            if not sys.stdin.isatty():
                raise ValueError('API key entry requires a terminal; use OPENROUTER_API_KEY for automation')
            key = getpass.getpass('OpenRouter API key (blank keeps existing key): ')
            preferences.provider(args.provider, api_key=key or None)
            print('Default provider saved.')
        elif args.command == 'model':
            preferences.model(args.model, provider=args.provider)
            print('Default model saved.')
        else:
            from .terminal import Playground
            from pydis.harness.default import default
            settings = preferences.resolve(provider=args.provider, model=args.model)
            Playground(lambda: default(settings), model=settings.model).run()
    except ImportError:
        print('Install terminal support: pip install "pydis-harness[terminal]"', file=sys.stderr)
        return 2
    except (ValueError, OSError) as error:
        # Parsing errors may contain secret file contents; do not print raw exceptions.
        import tomllib
        message = 'Invalid TOML configuration.' if isinstance(error, tomllib.TOMLDecodeError) else str(error)
        print(message, file=sys.stderr)
        return 2
    except (KeyboardInterrupt, EOFError):
        return 130
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
