"""CLI entry point: python -m datagen [config_path]"""

import sys

from datagen.config import load_config
from datagen.simulator import Simulator
from datagen.writers import write_outputs


def main() -> None:
    config_path = sys.argv[1] if len(sys.argv) > 1 else "config/datagen.yaml"
    config = load_config(config_path)
    result = Simulator(config).run()
    write_outputs(result, config.output_dir, batch_format=config.batch_format)
    print(
        f"Generated {len(result.transactions)} transactions for {len(result.customers)} customers "
        f"/ {len(result.accounts)} accounts, "
        f"{len(result.labels)} injected scenarios, {len(result.corruptions)} corrupted rows "
        f"-> {config.output_dir}"
    )


if __name__ == "__main__":
    main()
