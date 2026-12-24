import { chmod as setMode, mkdir as makeFolder, readFile as pullBytes, writeFile as pushBytes } from 'node:fs/promises';
import { resolve as fullPath } from 'node:path';

const inputHome = process.env.MAKEFUN_BOT_DIR ?? '/bot';
const outputHome = process.env.MAKEFUN_OUTPUT_DIR ?? '/output';
const fileOut = fullPath(outputHome, 'PREDICTED.json');
await makeFolder(outputHome, { recursive: true });
await pushBytes(fileOut, await pullBytes(fullPath(inputHome, 'PREDICTED.json')), { mode: 0o644 });
await setMode(fileOut, 0o644);
