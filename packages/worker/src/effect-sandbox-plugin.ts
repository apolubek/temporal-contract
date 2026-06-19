/**

 https://github.com/Effect-TS/effect/issues/5986

 * Webpack plugin that makes Effect runtime sandbox-safe inside Temporal
 * workflows.
 *
 * Background:
 * - Temporal's workflow sandbox freezes core JS prototypes including `Error`.
 * - Effect's runtime initializes by assigning to `Error.stackTraceLimit`
 *   (see effect/src/internal/context.ts), which throws
 *   `Cannot assign to read only property 'stackTraceLimit'` in the sandbox
 *   and prevents the module from loading at all.
 *
 * Fix: rewrite every `Error.stackTraceLimit = X` (and similar) assignment in
 * the bundled workflow JS to wrap it in a try/catch so the sandbox no longer
 * trips at module init. The mutation is a debug aid (controls stack depth in
 * thrown errors) — silently dropping it under the sandbox is acceptable.
 *
 * Apply via `bundlerOptions.webpackConfigHook` when calling Temporal's
 * `Worker.create`. The library's `createWorker` wires this in automatically.
 */

// Loose webpack types — the real ones live in `webpack` which is a transitive
// dep of `@temporalio/worker`. Typing the surface we touch keeps `any` out
// without forcing a direct webpack dep on consumers.
type WebpackSource = {
  source: () => string | Buffer;
};

type WebpackCompilation = {
  assets: Record<string, WebpackSource>;
};

type WebpackCompilerHook = {
  tapAsync: (
    name: string,
    fn: (compilation: WebpackCompilation, callback: () => void) => void,
  ) => void;
};

type WebpackCompiler = {
  hooks: {
    emit: WebpackCompilerHook;
  };
};

export class EffectSandboxPlugin {
  apply(compiler: WebpackCompiler): void {
    compiler.hooks.emit.tapAsync("EffectSandboxPlugin", (compilation, callback) => {
      for (const [filename, asset] of Object.entries(compilation.assets)) {
        if (!filename.endsWith(".js")) continue;
        const raw = asset.source();
        const original = typeof raw === "string" ? raw : raw.toString("utf8");
        const source = original
          // `globalThis.Error.stackTraceLimit = X`
          .replace(
            /globalThis\.Error\.stackTraceLimit\s*=\s*([^;,\n\r)]+)/g,
            "(function(){try{globalThis.Error.stackTraceLimit=$1}catch(e){}})()",
          )
          // Bare `Error.stackTraceLimit = X`
          .replace(
            /(?<![.\w])Error\.stackTraceLimit\s*=\s*([^;,\n\r)]+)/g,
            "(function(){try{Error.stackTraceLimit=$1}catch(e){}})()",
          )
          // Minified alias `Err.stackTraceLimit = X`
          .replace(
            /Err\.stackTraceLimit\s*=\s*([^;,\n\r)]+)/g,
            "(function(){try{Err.stackTraceLimit=$1}catch(e){}})()",
          );
        compilation.assets[filename] = { source: () => source };
      }
      callback();
    });
  }
}
