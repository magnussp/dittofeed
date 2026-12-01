// yarn workspace backend-lib ts-node scripts/replayWorkflowHistories.ts --dir=/path/to/histories
//
// Replays workflow histories exported with
// `tctl workflow show -w <id> -r <run> --output_filename <file>.json` against the
// current workflow code, to check that a change is compatible with workflows
// that are already running. Histories contain user data: keep them out of the repo.
import { historyFromJSON } from "@temporalio/common/lib/proto-utils";
import { Worker } from "@temporalio/worker";
import fs from "fs";
import path from "path";
import yargs from "yargs";
import { hideBin } from "yargs/helpers";

async function replayWorkflowHistories() {
  const argv = await yargs(hideBin(process.argv))
    .options({
      dir: { type: "string", demandOption: true },
    })
    .strict()
    .parse();

  const files = fs
    .readdirSync(argv.dir)
    .filter((f) => f.endsWith(".json"))
    .sort();

  const histories = files.map((file) => ({
    workflowId: file,
    history: historyFromJSON(
      JSON.parse(fs.readFileSync(path.join(argv.dir, file), "utf8")),
    ),
  }));

  const results = Worker.runReplayHistories(
    {
      workflowsPath: require.resolve(
        path.join(__dirname, "..", "src/temporal/workflows"),
      ),
    },
    histories,
  );

  let failed = 0;
  for await (const result of results) {
    if (result.error) {
      failed += 1;
      // eslint-disable-next-line no-console
      console.log(`FAIL ${result.workflowId}: ${result.error.message}`);
    } else {
      // eslint-disable-next-line no-console
      console.log(`ok   ${result.workflowId}`);
    }
  }
  // eslint-disable-next-line no-console
  console.log(`${files.length - failed}/${files.length} histories replayed`);
  if (failed > 0) {
    process.exit(1);
  }
}

replayWorkflowHistories().catch((err) => {
  // eslint-disable-next-line no-console
  console.error(err);
  process.exit(1);
});
