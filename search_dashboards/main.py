import looker_sdk
from looker_sdk.sdk.api40.models import Dashboard
from typing import List, Sequence, cast
import dotenv
from concurrent.futures import ThreadPoolExecutor, wait, ALL_COMPLETED

dotenv.load_dotenv()

sdk = looker_sdk.init40()


def fetch_dashboards(offset, limit, deleted) -> Sequence[Dashboard]:
    print(
        f"Fetching {'deleted dashboards' if deleted else 'dashboards'} from {offset} to {offset + limit}"
    )
    return sdk.search_dashboards(
        limit=limit, offset=offset, sorts="id", deleted="true" if deleted else None
    )


def execute_batch(limit, batch_size, deleted) -> List[Dashboard]:
    dashboards: List[Dashboard] = []
    offset = 0
    with ThreadPoolExecutor(max_workers=batch_size) as executor:
        while True:
            # Create a batch of offsets to fetch in parallel
            offsets = [offset + (i * limit) for i in range(batch_size)]
            futures = []
            batch_complete = False
            for off in offsets:
                futures.append(executor.submit(fetch_dashboards, off, limit, deleted))
            wait(futures, return_when=ALL_COMPLETED)
            for future in futures:
                result = cast(Dashboard, future.result())
                if result:
                    dashboards.extend(result)
                    # Check if this was the last page (fewer results than limit)
                    if len(result) < limit:
                        batch_complete = True
                else:
                    batch_complete = True

            # If we got fewer results than limit, we're done
            if batch_complete:
                break

            # Move to next batch
            offset += batch_size * limit

    return dashboards


active_dashboards = execute_batch(100, 10, True)
deleted_dashboards = execute_batch(1, 10, False)

print(len(active_dashboards))
print(len(deleted_dashboards))
