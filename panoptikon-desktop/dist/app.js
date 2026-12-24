const invoke = window.__TAURI__?.core?.invoke ?? (async () => { throw new Error('Desktop bridge is unavailable.'); });
const byId = (id) => document.getElementById(id);
function selectTab(name) {
  for (const tab of document.querySelectorAll('[role="tab"]')) {
    const selected = tab.dataset.tab === name;
    tab.setAttribute('aria-selected', String(selected));
    tab.tabIndex = selected ? 0 : -1;
  }
  for (const panel of document.querySelectorAll('.tab-panel')) panel.hidden = panel.dataset.panel !== name;
}
for (const tab of document.querySelectorAll('[role="tab"]')) {
  tab.addEventListener('click', () => selectTab(tab.dataset.tab));
  tab.addEventListener('keydown', (event) => {
    if (!['ArrowLeft', 'ArrowRight'].includes(event.key)) return;
    const tabs = [...document.querySelectorAll('[role="tab"]')];
    const next = (tabs.indexOf(tab) + (event.key === 'ArrowRight' ? 1 : -1) + tabs.length) % tabs.length;
    selectTab(tabs[next].dataset.tab);
    tabs[next].focus();
  });
}
function fail(error) { const box = byId('error'); box.hidden = false; box.textContent = String(error); }
function relativeTime(unix) {
  if (!unix) return 'Never';
  const seconds = Math.max(0, Math.floor(Date.now() / 1000) - unix);
  const relative = seconds < 60 ? 'just now' : seconds < 3600 ? `${Math.floor(seconds / 60)} minutes ago` : seconds < 86400 ? `${Math.floor(seconds / 3600)} hours ago` : `${Math.floor(seconds / 86400)} days ago`;
  return `${relative} (${new Date(unix * 1000).toLocaleString()})`;
}
function showUpdate(update) {
  const messages = {
    available: `Panoptikon Desktop ${update.target_version} is available. You have ${update.current_version}.`,
    checking: 'Checking for updates…',
    failed: 'Unable to check for updates.',
    current: `Panoptikon Desktop ${update.current_version} is up to date.`,
    unchecked: 'Panoptikon has not checked for updates yet.',
    disabled: `${update.updates_disabled_message || 'Update checks are disabled in development builds'}.`,
  };
  byId('update-version').textContent = messages[update.presentation_state] || messages.unchecked;
  byId('update-last-check').textContent = update.last_success_unix
    ? `Last checked successfully ${relativeTime(update.last_success_unix)}.`
    : 'Panoptikon has not completed an update check yet.';
  if (update.last_error && (update.presentation_state === 'failed' || !update.last_success_unix || update.last_error_unix > update.last_success_unix)) {
    byId('update-error').hidden = false;
    byId('update-error').textContent = `Last attempt failed ${relativeTime(update.last_error_unix)}: ${update.last_error}.`;
  } else byId('update-error').hidden = true;
  byId('automatic-updates').checked = update.check_automatically;
  byId('automatic-updates').disabled = update.updates_disabled;
  byId('check-updates').disabled = update.updates_disabled;
  byId('view-update').hidden = !update.available || update.updates_disabled;
}
const samplePath = navigator.userAgent.includes('Windows') ? 'C:\\Media\\example.jpg' : '/home/user/Media/example.jpg';
function formatArguments(args) {
  return args.map(value => value && !/[\s"']/.test(value) ? value : JSON.stringify(value)).join(' ');
}
function parseArguments(value) {
  const args = []; let argument = ''; let quote = ''; let started = false;
  const push = () => { if (started) args.push(argument); argument = ''; started = false; };
  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];
    if (quote) {
      if (character === quote) { quote = ''; continue; }
      if (character === '\\' && quote === '"' && ['"', '\\'].includes(value[index + 1])) { argument += value[index + 1]; index += 1; continue; }
      argument += character; started = true; continue;
    }
    if (/\s/.test(character)) { push(); continue; }
    if (character === '"' || character === "'") { quote = character; started = true; continue; }
    if (character === '\\' && value[index + 1] && /[\s"']/.test(value[index + 1])) { argument += value[index + 1]; index += 1; started = true; continue; }
    argument += character; started = true;
  }
  if (quote) throw new Error('Close the quoted argument.');
  push(); return args;
}
async function copyText(value) {
  if (navigator.clipboard?.writeText) {
    try { await navigator.clipboard.writeText(value); return; } catch { /* Use the selection fallback below. */ }
  }
  const input = document.createElement('textarea'); input.value = value; input.style.position = 'fixed'; input.style.opacity = '0'; document.body.append(input); input.select();
  const copied = document.execCommand('copy'); input.remove(); if (!copied) throw new Error('Copy failed.');
}
function placeholderReference() {
  const section = document.createElement('section'); section.dataset.panel = 'placeholders'; section.className = 'placeholder-reference';
  const heading = document.createElement('strong'); heading.textContent = 'Available placeholders';
  const help = document.createElement('p'); help.className = 'muted'; help.textContent = 'Panoptikon replaces these values when the action runs. Copy one, then paste it into the arguments or command field.';
  const list = document.createElement('div'); list.className = 'placeholder-list';
  for (const [value, description] of [['{path}', 'Full path to the file'], ['{folder}', 'Parent folder'], ['{filename}', 'File name and extension']]) {
    const item = document.createElement('div'); item.className = 'placeholder-item';
    const token = document.createElement('code'); token.textContent = value;
    const detail = document.createElement('span'); detail.textContent = description;
    const button = document.createElement('button'); button.type = 'button'; button.className = 'copy-placeholder'; button.title = `Copy ${value}`; button.setAttribute('aria-label', `Copy ${value} placeholder`);
    button.innerHTML = '<svg class="copy-source-icon" viewBox="0 0 24 24" aria-hidden="true"><rect x="9" y="9" width="11" height="11" rx="2"></rect><path d="M15 9V6a2 2 0 0 0-2-2H6a2 2 0 0 0-2 2v7a2 2 0 0 0 2 2h3"></path></svg><svg class="copy-success-icon" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 4 4L19 6"></path></svg>';
    let resetCopyState;
    button.onclick = async () => {
      try {
        await copyText(value); clearTimeout(resetCopyState); button.classList.remove('copied'); void button.offsetWidth; button.classList.add('copied'); button.title = `Copied ${value}`; button.setAttribute('aria-label', `Copied ${value}`);
        resetCopyState = setTimeout(() => { button.classList.remove('copied'); button.title = `Copy ${value}`; button.setAttribute('aria-label', `Copy ${value} placeholder`); }, 1600);
      } catch (error) { fail(error); }
    };
    item.append(token, detail, button); list.append(item);
  }
  section.append(heading, help, list); return section;
}
// Mirrors the Rust `quote_cmd` / `quote_posix`: inside a cmd double-quoted
// region `& | < > ^ ( )` are inert and `"` cannot be escaped (so it is
// dropped); inside POSIX single quotes everything is literal except `'`.
function quoteShellValue(value) {
  return navigator.userAgent.includes('Windows') ? `"${value.replaceAll('"', '')}"` : `'${value.replaceAll("'", "'\\''")}'`;
}
// Single pass, mirroring the Rust `substitute_placeholders`: chained
// replaceAll calls run over text an earlier call already emitted, so a value
// containing the literal text {filename} would be substituted a second time.
function expandPlaceholders(template, values, quote) {
  let output = ''; let rest = template;
  for (;;) {
    const open = rest.indexOf('{');
    if (open < 0) { output += rest; return output; }
    output += rest.slice(0, open); rest = rest.slice(open);
    const token = Object.keys(values).find(name => rest.startsWith(name));
    if (token) { output += quote ? quoteShellValue(values[token]) : values[token]; rest = rest.slice(token.length); }
    else { output += '{'; rest = rest.slice(1); }
  }
}
function commandPreview(box) {
  const mode = box.querySelector('[data-field=mode]').value;
  if (mode === 'system_default') return 'System default';
  const path = box.querySelector('[data-field=test_path]').value || samplePath;
  const folder = path.replace(/[\\/][^\\/]*$/, '') || path; const filename = path.split(/[\\/]/).pop() || '';
  const values = { '{path}': path, '{folder}': folder, '{filename}': filename };
  // The relay quotes the clipboard verb's shell values because its {filename}
  // is remote-supplied; direct modes hand every value to the OS as its own
  // argv entry, so they are raw for every verb.
  const expand = value => expandPlaceholders(value, values, false);
  if (mode === 'custom_shell') return expandPlaceholders(box.querySelector('[data-field=shell_command]').value, values, box.dataset.command === 'copy_to_clipboard');
  const program = expand(box.querySelector('[data-field=program]').value);
  let args;
  try { args = parseArguments(box.querySelector('[data-field=args]').value).map(value => `"${expand(value)}"`); }
  catch (error) { return `Invalid arguments: ${error.message}`; }
  return [`"${program}"`, ...args].join(' ');
}
function updateCommandCard(box) {
  const mode = box.querySelector('[data-field=mode]').value;
  box.querySelector('[data-panel=direct]').hidden = !['specific_application', 'custom_direct'].includes(mode);
  box.querySelector('[data-panel=shell]').hidden = mode !== 'custom_shell';
  box.querySelector('[data-panel=placeholders]').hidden = mode === 'system_default';
  const help = box.querySelector('[data-role=method-help]');
  const programLabel = box.querySelector('[data-role=program-label]');
  const program = box.querySelector('[data-field=program]');
  const chooseProgram = box.querySelector('[data-role=choose-program]');
  const descriptions = {
    system_default: 'Uses the application associated with this file type by your operating system. No placeholders are needed.',
    specific_application: 'Always opens with an application you choose. It is launched directly, without a shell.',
    custom_direct: 'Runs an executable by name or path, directly and without a shell. Use this for tools available on PATH.',
    custom_shell: 'Runs a complete command through the system shell. Use only when pipes, redirects, variables, or other shell features are required.',
  };
  help.textContent = descriptions[mode];
  if (['specific_application', 'custom_direct'].includes(mode)) {
    const specific = mode === 'specific_application';
    programLabel.firstChild.textContent = specific ? 'Application' : 'Executable name or path';
    program.placeholder = specific ? 'Choose or enter an application path' : 'For example: mpv';
    chooseProgram.hidden = !specific;
  }
  box.querySelector('[data-role=preview]').textContent = commandPreview(box);
}
function commandEditor(container, commands) {
  container.replaceChildren();
  for (const [key, label] of [['open_file', 'Open File'], ['reveal_in_folder', 'Show in Folder'], ['copy_to_clipboard', 'Copy to Clipboard']]) {
    const spec = commands[key] || { mode: 'system_default', program: '', args: [], shell_command: '' };
    const box = document.createElement('fieldset'); box.dataset.command = key; box.className = 'command-card';
    const legend = document.createElement('legend'); legend.textContent = label;
    const methodLabel = document.createElement('label'); methodLabel.className = 'method-field'; methodLabel.textContent = 'Method';
    const mode = document.createElement('select'); mode.dataset.field = 'mode';
    // "Choose an application" is meaningless for a clipboard write, so the
    // clipboard verb offers only System default / Custom (direct) / Custom
    // (shell). Custom modes still require a path placeholder (readCommand).
    const modeOptions = [['system_default','System default'], ['specific_application','Choose an application'], ['custom_direct','Executable from PATH'], ['custom_shell','Shell command (advanced)']].filter(([value]) => key !== 'copy_to_clipboard' || value !== 'specific_application');
    for (const [value, text] of modeOptions) { const option = document.createElement('option'); option.value = value; option.textContent = text; mode.append(option); }
    let modeValue = spec.mode || (spec.shell_command ? 'custom_shell' : spec.program ? 'custom_direct' : 'system_default');
    // A hand-edited `mode = "specific_application"` has no option on this row.
    // Show it as the equivalent direct mode — same program, same arguments,
    // same execution — and say so, rather than silently falling back to
    // System default and discarding the command on the next Save.
    let modeNotice = '';
    if (key === 'copy_to_clipboard' && modeValue === 'specific_application') {
      modeValue = 'custom_direct';
      modeNotice = 'This action was configured to use a chosen application, which Copy to Clipboard does not offer. It is shown as “Executable from PATH”; the program and arguments are unchanged and saving keeps them.';
    }
    mode.value = modeValue; methodLabel.append(mode);
    const methodHelp = document.createElement('p'); methodHelp.dataset.role = 'method-help'; methodHelp.className = 'method-help muted';
    const modeNoticeElement = document.createElement('p'); modeNoticeElement.className = 'warning'; modeNoticeElement.textContent = modeNotice; modeNoticeElement.hidden = !modeNotice;

    const direct = document.createElement('div'); direct.dataset.panel = 'direct'; direct.className = 'command-panel';
    const programLabel = document.createElement('label'); programLabel.dataset.role = 'program-label'; programLabel.append('Application or executable');
    const programRow = document.createElement('div'); programRow.className = 'picker-row';
    const program = document.createElement('input'); program.dataset.field = 'program'; program.value = spec.program || ''; program.placeholder = 'Choose or enter an executable';
    const chooseProgram = document.createElement('button'); chooseProgram.type = 'button'; chooseProgram.dataset.role = 'choose-program'; chooseProgram.textContent = 'Choose application…'; chooseProgram.onclick = async () => { const value = await invoke('choose_file_action_application'); if (value) { program.value = value; updateCommandCard(box); } };
    programRow.append(program, chooseProgram); programLabel.append(programRow); direct.append(programLabel);
    const argsLabel = document.createElement('label'); argsLabel.append('Arguments');
    const args = document.createElement('input'); args.dataset.field = 'args'; args.value = formatArguments(spec.args || []); args.placeholder = '{path}';
    if (mode.value === 'specific_application' && !args.value.trim()) args.value = '{path}';
    const argsHelp = document.createElement('small'); argsHelp.className = 'muted'; argsHelp.textContent = 'Enter arguments on one line. Put quotes around text that must remain one argument.';
    argsLabel.append(args, argsHelp); direct.append(argsLabel);

    const shellPanel = document.createElement('div'); shellPanel.dataset.panel = 'shell'; shellPanel.className = 'command-panel';
    const warning = document.createElement('p'); warning.className = 'warning'; warning.textContent = 'Shell commands can execute arbitrary programs and scripts. Paths are inserted exactly where placeholders appear.';
    const shell = document.createElement('textarea'); shell.rows = 4; shell.dataset.field = 'shell_command'; shell.value = spec.shell_command || ''; shell.placeholder = 'Shell command'; shellPanel.append(warning, shell);

    const placeholders = placeholderReference();
    const previewLabel = document.createElement('strong'); previewLabel.textContent = 'Expanded preview';
    const preview = document.createElement('code'); preview.dataset.role = 'preview'; preview.className = 'command-preview';
    const testRow = document.createElement('div'); testRow.className = 'test-row';
    const testPath = document.createElement('input'); testPath.dataset.field = 'test_path'; testPath.placeholder = 'Choose a local test file';
    const chooseTest = document.createElement('button'); chooseTest.type = 'button'; chooseTest.textContent = 'Choose test file…'; chooseTest.onclick = async () => { const value = await invoke('choose_file_action_test_file'); if (value) { testPath.value = value; updateCommandCard(box); } };
    // `action` decides the substitution the backend uses (the clipboard verb's
    // values are shell-quoted), so the test must run the row's own verb. The
    // dataset value is already the wire value RelayAction deserializes.
    const runTest = document.createElement('button'); runTest.type = 'button'; runTest.textContent = 'Test action'; runTest.onclick = async () => { try { if (!testPath.value) throw new Error('Choose a test file first.'); const result = await invoke('test_file_action', { command: readCommand(box), path: testPath.value, action: box.dataset.command }); status.textContent = `${result.message}. Preview: ${result.preview}`; status.className = result.exit_code && result.exit_code !== 0 ? 'inline-error' : 'success'; } catch (error) { status.textContent = String(error); status.className = 'inline-error'; } };
    testRow.append(testPath, chooseTest, runTest);
    const status = document.createElement('p'); status.setAttribute('aria-live', 'polite'); status.className = 'command-status muted';
    const reset = document.createElement('button'); reset.type = 'button'; reset.className = 'reset-action'; reset.textContent = 'Reset to Default'; reset.onclick = () => { mode.value = 'system_default'; program.value = ''; args.value = ''; shell.value = ''; updateCommandCard(box); };
    const methodRow = document.createElement('div'); methodRow.className = 'method-row'; methodRow.append(methodLabel, reset);
    box.append(legend, methodRow, modeNoticeElement, methodHelp, direct, shellPanel, placeholders, previewLabel, preview, testRow, status);
    box.addEventListener('input', () => updateCommandCard(box));
    mode.addEventListener('change', () => { if (mode.value === 'specific_application' && !args.value.trim()) args.value = '{path}'; updateCommandCard(box); });
    updateCommandCard(box); container.append(box);
  }
}
function readCommand(box) {
  const mode = box.querySelector('[data-field=mode]').value;
  const program = ['specific_application', 'custom_direct'].includes(mode) ? box.querySelector('[data-field=program]').value.trim() : '';
  const shell_command = mode === 'custom_shell' ? box.querySelector('[data-field=shell_command]').value.trim() : '';
  const args = ['specific_application', 'custom_direct'].includes(mode) ? parseArguments(box.querySelector('[data-field=args]').value) : [];
  if (mode !== 'system_default' && !program && !shell_command) throw new Error('Choose an application or enter a command.');
  if (mode !== 'system_default' && ![program, shell_command, ...args].some(value => /\{(?:path|folder|filename)\}/.test(value))) throw new Error('Each custom action must use at least one path placeholder.');
  // The relay quotes the clipboard command's placeholders automatically (its
  // {filename} is remote-supplied), so a quote in the template would be
  // rejected on save. Surface a friendly message before the round-trip; the
  // backend remains the enforcer.
  if (box.dataset.command === 'copy_to_clipboard' && mode === 'custom_shell' && /["']/.test(shell_command)) throw new Error("The clipboard command's placeholders are quoted automatically; remove the quotes from your shell command.");
  return { mode, program, shell_command, args };
}
function readCommands(container) { const result = {}; for (const box of container.querySelectorAll('[data-command]')) result[box.dataset.command] = readCommand(box); return result; }
function mappingEditor(item) {
  const card = document.createElement('article'); card.dataset.instance = item.id;
  const title = document.createElement('strong'); title.textContent = item.name;
  const detail = document.createElement('p'); detail.textContent = `${item.server_url} — ${item.origins.join(', ')}`;
  card.append(title, detail);
  for (const mapping of item.mappings) {
    const row = document.createElement('div'); row.className = 'mapping-row';
    const remote = document.createElement('input'); remote.value = mapping.remote; remote.placeholder = 'Server folder';
    const local = document.createElement('input'); local.value = mapping.local; local.placeholder = 'Choose the matching folder, or leave blank to skip';
    const browse = document.createElement('button'); browse.textContent = 'Choose folder…'; browse.onclick = async () => { const folder = await invoke('choose_relay_folder'); if (folder) local.value = folder; };
    const remove = document.createElement('button'); remove.textContent = 'Remove'; remove.onclick = () => row.remove();
    row.append(remote, local, browse, remove); card.append(row);
  }
  const add = document.createElement('button'); add.textContent = '+ Add mapping'; add.onclick = () => { item.mappings.push({ remote: '', local: '' }); const replacement = mappingEditor(item); card.replaceWith(replacement); };
  const save = document.createElement('button'); save.textContent = 'Save mappings'; save.onclick = async () => {
    const mappings = [...card.querySelectorAll('.mapping-row')].map(row => { const inputs = row.querySelectorAll('input'); return { remote: inputs[0].value.trim(), local: inputs[1].value.trim() }; }).filter(mapping => mapping.remote);
    await invoke('relay_set_mappings', { instanceId: item.id, mappings }); await refresh();
  };
  const revoke = document.createElement('button'); revoke.textContent = 'Revoke'; revoke.onclick = async () => {
    if (!confirm(`Revoke Relay access for ${item.name}?`)) return;
    const status = byId('relay-management-status'); const buttons = [...card.querySelectorAll('button')];
    buttons.forEach(button => { button.disabled = true; }); revoke.textContent = 'Revoking…'; status.className = 'command-status muted'; status.textContent = `Revoking ${item.name}…`;
    try {
      await invoke('relay_revoke', { instanceId: item.id }); card.remove(); status.className = 'command-status success'; status.textContent = `${item.name} was revoked. Return to the Panoptikon page to pair again.`;
    } catch (error) {
      buttons.forEach(button => { button.disabled = false; }); revoke.textContent = 'Revoke'; status.className = 'command-status inline-error'; status.textContent = `Could not revoke ${item.name}.`; fail(error);
    }
  };
  const actions = document.createElement('div'); actions.className = 'button-row mapping-actions'; actions.append(add, save, revoke);
  card.append(actions); return card;
}
let serverConfiguration = null;
let serverConfigurationDirty = false;
function sourceDescription(field) {
  return field.source.type === 'environment'
    ? `Set by ${field.source.variable} in .env; its TOML environment reference is preserved.`
    : '';
}
function renderSource(id, field) {
  const element = byId(id);
  element.textContent = sourceDescription(field);
  element.hidden = !element.textContent;
}
function renderGpuMemory(memory) {
  byId('gpu-memory').hidden = !memory.local_inference;
  byId('gpu-memory-mode').value = memory.margin ? 'margin' : 'default';
  const percent = String(memory.margin ? Number((memory.margin.value * 100).toFixed(4)) : 10);
  byId('gpu-memory-margin').value = percent;
  byId('gpu-memory-margin').dataset.rendered = percent;
  renderSource('gpu-memory-source', memory.margin ?? { source: { type: 'toml' } });
  updateGpuMemory();
}
function updateGpuMemory() {
  const memory = serverConfiguration.performance.gpu_memory;
  const custom = byId('gpu-memory-mode').value === 'margin';
  byId('gpu-memory-margin-field').hidden = !custom;
  const help = custom
    ? 'Keeps free this percentage of the GPU memory other programs use, with no upper limit. 0 keeps nothing free.'
    : memory.flat_default
      ? 'Keeps 1 GiB free on each NVIDIA GPU. When a GPU is full, the NVIDIA driver moves memory to system RAM, and inference becomes several times slower.'
      : 'Keeps free 10 % of the GPU memory other programs use: at most 1 GiB and at least 3 % of the GPU.';
  const gpus = memory.custom_gpus === 0 ? ''
    : memory.custom_gpus === 1 ? ' One GPU has its own margin in the config file, which applies to it instead.'
      : ` ${memory.custom_gpus} GPUs have their own margin in the config file, which applies to them instead.`;
  byId('gpu-memory-help').textContent =
    help + ' Inference in RAM (on the CPU, or on a Mac\'s GPU) always leaves a tenth of RAM free (2 GiB to 16 GiB), whatever the margin.' + gpus;
}
function readGpuMargin() {
  if (byId('gpu-memory-mode').value === 'default') return null;
  const input = byId('gpu-memory-margin');
  const loaded = serverConfiguration.performance.gpu_memory.margin;
  // An unedited field sends the value as loaded, not its rounded display.
  if (loaded && input.value === input.dataset.rendered) return loaded.value;
  const percent = input.value.trim() === '' ? Number.NaN : Number(input.value);
  if (!(percent >= 0 && percent <= 100)) throw new Error('GPU memory margin must be between 0 and 100 %.');
  return Number((percent / 100).toFixed(6));
}
// Label, minimum and maximum of each setting whose empty field means the default.
const advancedSettings = {
  max_concurrent_loads: ['Models loading at once', 1, 64],
  load_failure_cooldown_secs: ['Pause after a failed load', 0, 86400],
  load_failure_cooldown_max_secs: ['Longest pause', 0, 86400],
  cap_fraction: ['GPU memory limit', 1, 100],
  knee_max_bucket_dispersion: ['Noise allowed in speed measurements', 1, 100],
};
const percentSettings = ['cap_fraction', 'knee_max_bucket_dispersion'];
const advancedInput = key => byId(key.replaceAll('_', '-'));
function renderAdvancedSettings(fields) {
  for (const key of Object.keys(advancedSettings)) {
    const field = fields[key];
    const input = advancedInput(key);
    input.value = field ? (percentSettings.includes(key) ? Number((field.value * 100).toFixed(4)) : field.value) : '';
    input.dataset.rendered = input.value;
    renderSource(`${input.id}-source`, field ?? { source: { type: 'toml' } });
  }
  byId('batch-sizing').value = fields.batch_sizing?.value ?? 'balanced';
  renderSource('batch-sizing-source', fields.batch_sizing ?? { source: { type: 'toml' } });
}
function readAdvancedSettings() {
  const values = {};
  const loaded = serverConfiguration.performance.advanced.batch_sizing?.value;
  const sizing = byId('batch-sizing').value || loaded;
  // Balanced is the default: choosing it removes the key.
  values.batch_sizing = sizing === 'balanced' && sizing !== loaded ? null : sizing;
  for (const [key, [label, minimum, maximum]] of Object.entries(advancedSettings)) {
    const input = advancedInput(key);
    const share = percentSettings.includes(key);
    const value = Number(input.value);
    // An unedited field sends the value as loaded, not its rounded display.
    if (input.value === input.dataset.rendered && !input.validity.badInput) values[key] = serverConfiguration.performance.advanced[key]?.value ?? null;
    else if (input.value === '' && !input.validity.badInput) values[key] = null;
    else if (input.value === '' || value < minimum || value > maximum || !(share || Number.isInteger(value))) throw new Error(`${label} must be between ${minimum} and ${maximum}, or empty.`);
    else values[key] = share ? Number((value / 100).toFixed(6)) : value;
  }
  return values;
}
function showSetting(id) {
  if (id === 'accelerator') {
    selectTab('server');
    byId('accelerator').scrollIntoView({ block: 'center' });
    byId('accelerator-choice').focus();
    return;
  }
  if (id !== 'gpu-memory') return;
  selectTab('server');
  byId('gpu-memory').scrollIntoView({ block: 'center' });
  byId('gpu-memory-mode').focus();
}
let lastEditedPort = 'lan-port';
function validatePortConflict(changedPort = lastEditedPort) {
  lastEditedPort = changedPort || lastEditedPort;
  const localPort = Number(byId('local-port').value);
  const lanPort = Number(byId('lan-port').value);
  const conflict = byId('lan-enabled').checked && localPort > 0 && localPort === lanPort;
  for (const id of ['local-port', 'lan-port']) {
    const input = byId(id);
    const error = byId(`${id}-error`);
    input.removeAttribute('aria-invalid');
    input.setCustomValidity('');
    error.hidden = true;
    error.textContent = '';
  }
  if (conflict) {
    const targetId = changedPort === 'local-port' ? 'local-port' : 'lan-port';
    const otherName = targetId === 'local-port' ? 'LAN port' : 'local port';
    const input = byId(targetId);
    const error = byId(`${targetId}-error`);
    const message = `Choose a different port; ${otherName} already uses ${localPort}.`;
    input.setAttribute('aria-invalid', 'true');
    input.setCustomValidity(message);
    error.textContent = message;
    error.hidden = false;
  }
  byId('save-server-configuration').disabled = conflict;
  return !conflict;
}
function updateLanDefaultOptions() {
  if (!serverConfiguration) return;
  const all = byId('lan-all-databases').checked;
  const selected = all
    ? serverConfiguration.databases
    : [...byId('lan-databases').querySelectorAll('input:checked')].map(input => input.value);
  const current = byId('lan-default-database').value || serverConfiguration.lan.default_database;
  const values = selected.length ? selected : [current];
  byId('lan-default-database').replaceChildren(...values.map(value => {
    const option = document.createElement('option'); option.value = value; option.textContent = value; return option;
  }));
  byId('lan-default-database').value = values.includes(current) ? current : values[0];
  byId('lan-databases').disabled = all || serverConfiguration.lan.mode === 'custom';
}
function updateLanVisibility() {
  const custom = serverConfiguration?.lan.mode === 'custom';
  const enabled = byId('lan-enabled').checked;
  byId('lan-fields').hidden = !enabled && !custom;
  for (const field of byId('lan-fields').querySelectorAll('input, select')) field.disabled = custom || (!enabled && field.id !== 'lan-enabled');
  updateLanDefaultOptions();
}
function renderServerConfiguration(configuration) {
  serverConfiguration = configuration;
  byId('accelerator').hidden = !configuration.managed_python;
  const choice = byId('accelerator-choice');
  for (const option of choice.options) {
    option.disabled = !configuration.accelerator_choices.includes(option.value);
  }
  choice.value = configuration.accelerator.value;
  const source = configuration.accelerator.source;
  byId('accelerator-source').hidden = source.type !== 'environment';
  byId('accelerator-source').textContent = source.type === 'environment'
    ? `Uses ${source.variable}. Setup preserves this reference and edits .env unless the launch environment controls it.`
    : '';
  byId('gfx-row').hidden = !configuration.accelerator_choices.includes('rocm');
  byId('gfx-override').value = configuration.gfx_override;
  byId('local-port').value = configuration.local_port.value;
  renderSource('local-port-source', configuration.local_port);
  byId('prewarm-enabled').checked = configuration.performance.prewarm_enabled.value;
  renderSource('prewarm-enabled-source', configuration.performance.prewarm_enabled);
  byId('prewarm-lazy').checked = configuration.performance.prewarm_lazy.value;
  renderSource('prewarm-lazy-source', configuration.performance.prewarm_lazy);
  byId('loader-concurrency').value = configuration.performance.loader_concurrency.value;
  renderSource('loader-concurrency-source', configuration.performance.loader_concurrency);
  byId('intermediate-budget').value = configuration.performance.intermediate_data_budget_mb.value;
  renderSource('intermediate-budget-source', configuration.performance.intermediate_data_budget_mb);
  byId('embedding-cache-size').value = configuration.performance.embedding_cache_size.value;
  renderSource('embedding-cache-source', configuration.performance.embedding_cache_size);
  renderGpuMemory(configuration.performance.gpu_memory);
  renderAdvancedSettings(configuration.performance.advanced);
  byId('search-cache-size').value = configuration.search_cache.size_mb.value;
  renderSource('search-cache-size-source', configuration.search_cache.size_mb);
  byId('search-cache-enabled').checked = configuration.search_cache.policy_enabled;
  const custom = configuration.lan.mode === 'custom';
  byId('lan-enabled').checked = configuration.lan.mode === 'managed';
  byId('lan-enabled').disabled = custom;
  byId('lan-port').value = configuration.lan.port;
  renderSource('lan-port-source', { source: configuration.lan.port_source ?? { type: 'toml' } });
  byId('lan-all-databases').checked = configuration.lan.allowed_databases === null;
  byId('lan-custom').hidden = !custom;
  byId('lan-custom').textContent = custom ? `${configuration.lan.explanation} The simplified controls are read-only; use “Open Config Files” to retain full control.` : '';
  const allowed = new Set(configuration.lan.allowed_databases ?? configuration.databases);
  byId('lan-databases').replaceChildren(...configuration.databases.map(database => {
    const label = document.createElement('label'); const input = document.createElement('input');
    input.type = 'checkbox'; input.value = database; input.checked = allowed.has(database);
    input.addEventListener('change', updateLanDefaultOptions); label.append(input, database); return label;
  }));
  byId('lan-default-database').dataset.selected = configuration.lan.default_database;
  updateLanVisibility();
  validatePortConflict();
  const options = [...byId('lan-default-database').options].map(option => option.value);
  byId('lan-default-database').value = options.includes(configuration.lan.default_database) ? configuration.lan.default_database : options[0] || '';
  serverConfigurationDirty = false;
}
async function loadServerConfiguration(force = false) {
  if (serverConfigurationDirty && !force) return;
  renderServerConfiguration(await invoke('get_server_configuration'));
}
function positiveInteger(id, label, minimum, maximum) {
  // Number('') is 0, so an empty or blank field would otherwise be saved as
  // zero — silently disabling a cache while reporting success.
  const raw = byId(id).value.trim();
  const value = raw === '' ? Number.NaN : Number(raw);
  if (!Number.isInteger(value) || value < minimum || value > maximum) throw new Error(`${label} must be between ${minimum} and ${maximum}.`);
  return value;
}
function readServerConfiguration() {
  if (!serverConfiguration) throw new Error('Server configuration has not loaded yet.');
  const custom = serverConfiguration.lan.mode === 'custom';
  const lanEnabled = !custom && byId('lan-enabled').checked;
  const allDatabases = byId('lan-all-databases').checked;
  const allowed = allDatabases ? null : [...byId('lan-databases').querySelectorAll('input:checked')].map(input => input.value);
  return {
    revision: serverConfiguration.revision,
    local_port: positiveInteger('local-port', 'Local port', 1, 65535),
    lan: custom ? {
      enabled: false,
      port: serverConfiguration.lan.port,
      allowed_databases: serverConfiguration.lan.allowed_databases,
      default_database: serverConfiguration.lan.default_database,
    } : {
      enabled: lanEnabled,
      port: positiveInteger('lan-port', 'LAN port', 1, 65535),
      allowed_databases: allowed,
      default_database: byId('lan-default-database').value || 'default',
    },
    performance: {
      prewarm_enabled: byId('prewarm-enabled').checked,
      prewarm_lazy: byId('prewarm-lazy').checked,
      loader_concurrency: positiveInteger('loader-concurrency', 'Concurrent file loaders', 1, 256),
      intermediate_data_budget_mb: positiveInteger('intermediate-budget', 'Intermediate-data memory', 64, 1048576),
      embedding_cache_size: positiveInteger('embedding-cache-size', 'Embedding cache size', 0, 65536),
      gpu_margin: readGpuMargin(),
      advanced: readAdvancedSettings(),
    },
    search_cache_enabled: byId('search-cache-enabled').checked,
  };
}
function renderSearchCacheStats(stats) {
  const mb = value => (value / 1048576).toFixed(1);
  byId('search-cache-stats').textContent = stats.capacity_bytes === 0
    ? 'The cache is disabled (size 0).'
    : `${stats.entries} entries, ${mb(stats.used_bytes)} of ${mb(stats.capacity_bytes)} MB used. ${stats.hits} hits, ${stats.misses} misses, ${stats.stale_hits} invalidated, ${stats.evictions} evicted.`;
}
async function refreshSearchCacheStats() {
  try { renderSearchCacheStats(await invoke('get_search_cache_stats')); }
  catch { byId('search-cache-stats').textContent = 'Statistics are available while the Server is running.'; }
}
function searchCacheStatus(message, ok) {
  const status = byId('search-cache-status');
  status.textContent = message;
  status.className = ok ? 'command-status success' : 'command-status inline-error';
}
async function refresh() {
  try {
    const status = await invoke('get_status');
    const warnings = await invoke('get_startup_warnings');
    if (warnings.length) {
      const box = byId('error'); box.hidden = false;
      box.textContent = `Recovered from invalid settings:\n${warnings.join('\n')}`;
    }
    byId('state').textContent = status.state_label;
    byId('root').textContent = status.server_root;
    byId('port').textContent = status.port;
    // The way out of Desktop that does not depend on the operating system
    // agreeing to open a browser for us. It names Search rather than the site
    // root, which is of no use to a Desktop user.
    byId('address').textContent = `http://localhost:${status.port}/search`;
    byId('local').checked = status.local_server_enabled;
    byId('start-at-login').checked = status.start_at_login;
    if (!serverConfiguration) await loadServerConfiguration();
    showUpdate(await invoke('get_update_state'));
    const databaseReady = status.default_database_ready === true;
    byId('setup-title').textContent = databaseReady ? 'New Database' : 'Set Up Panoptikon';
    byId('setup-description').textContent = databaseReady
      ? 'Create a separate index database with its own folders, models, settings, and indexed data.'
      : 'Choose the folders and indexing options for your first database.';
    byId('setup-button').textContent = databaseReady ? 'Create New Database' : 'Continue Setup';
    byId('logs').textContent = (await invoke('log_tail', { lines: 150 })).join('\n') || 'No log entries yet.';
    await refreshSearchCacheStats();
    const relayStatus = await invoke('relay_status');
    byId('relay-enabled').checked = relayStatus.enabled;
    // Don't clobber the field while the user is editing it. share_cache_max_bytes
    // is bytes; the field is MB.
    if (document.activeElement !== byId('share-cache-size')) byId('share-cache-size').value = Math.round(relayStatus.share_cache_max_bytes / 1048576);
    if (!byId('file-commands').children.length) commandEditor(byId('file-commands'), await invoke('file_action_commands'));
    if (!byId('relay-instances').contains(document.activeElement)) byId('relay-instances').replaceChildren(...relayStatus.instances.map(mappingEditor));
  } catch (error) { fail(error); }
}
document.addEventListener('click', async (event) => {
  const button = event.target.closest('button'); if (!button) return;
  try {
    if (button.dataset.folder) await invoke('open_known_folder', { kind: button.dataset.folder });
    if (button.dataset.action === 'open') await invoke('open_action_command');
    if (button.dataset.action === 'setup') await invoke('open_setup_command');
    if (button.dataset.action === 'restart') await invoke('restart_server');
    if (button.dataset.action === 'updates') {
      if (button.disabled) return;
      button.disabled = true; const original = button.textContent; button.textContent = 'Checking…';
      try {
        const update = await invoke('check_for_updates'); showUpdate(update);
        if (update.available) await invoke('open_update_window');
        else if (update.presentation_state === 'current') alert(`Panoptikon Desktop ${update.current_version} is up to date.`);
      }
      catch (error) {
        const update = await invoke('get_update_state'); showUpdate(update);
        if (update.presentation_state !== 'failed') throw error;
      }
      finally { button.disabled = false; button.textContent = original; }
    }
    if (button.dataset.action === 'refresh') await refresh();
    if (button.dataset.action === 'quit' && confirm('Quit Panoptikon Desktop and stop the local Server?')) await invoke('quit_desktop');
  } catch (error) { fail(error); }
});
byId('view-update').addEventListener('click', () => invoke('open_update_window').catch(fail));
byId('automatic-updates').addEventListener('change', async (event) => {
  try { showUpdate(await invoke('set_automatic_update_checks', { enabled: event.target.checked })); }
  catch (error) { event.target.checked = !event.target.checked; fail(error); }
});
byId('local').addEventListener('change', async (event) => {
  const enabled = event.target.checked;
  if (!enabled && !confirm('Stop and disable the local Panoptikon Server? Relay and Desktop will remain available.')) { event.target.checked = true; return; }
  try { await invoke('set_local_server_enabled', { enabled, confirmed: true }); await refresh(); } catch (error) { fail(error); }
});
byId('start-at-login').addEventListener('change', async (event) => {
  const enabled = event.target.checked;
  try { await invoke('set_start_at_login', { enabled }); }
  catch (error) { event.target.checked = !enabled; fail(error); }
});
byId('copy-address').addEventListener('click', async () => {
  const address = byId('address').textContent;
  const status = byId('copy-address-status');
  let copied = false;
  try {
    await navigator.clipboard.writeText(address);
    copied = true;
  } catch {
    // The control window is not a secure origin on every platform, so the
    // clipboard API may be missing entirely; the legacy path still works.
    const field = document.createElement('textarea');
    field.value = address;
    document.body.appendChild(field);
    field.select();
    copied = document.execCommand('copy');
    field.remove();
  }
  status.textContent = copied ? 'Copied' : 'Press Ctrl+C to copy';
  if (!copied) {
    const range = document.createRange();
    range.selectNodeContents(byId('address'));
    const selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
  }
  window.setTimeout(() => { status.textContent = ''; }, 2500);
});
byId('relay-enabled').addEventListener('change', async (event) => {
  try { await invoke('set_relay_enabled', { enabled: event.target.checked }); await refresh(); } catch (error) { event.target.checked = !event.target.checked; fail(error); }
});
for (const section of [byId('network-settings'), byId('performance-settings')]) section.addEventListener('input', () => { serverConfigurationDirty = true; byId('server-configuration-status').textContent = ''; });
byId('lan-enabled').addEventListener('change', updateLanVisibility);
byId('gpu-memory-mode').addEventListener('change', updateGpuMemory);
byId('lan-all-databases').addEventListener('change', updateLanDefaultOptions);
byId('local-port').addEventListener('input', () => validatePortConflict('local-port'));
byId('lan-port').addEventListener('input', () => validatePortConflict('lan-port'));
byId('lan-enabled').addEventListener('change', () => validatePortConflict('lan-port'));
function acceleratorEdited() {
  return serverConfiguration && serverConfiguration.managed_python && (
    byId('accelerator-choice').value !== serverConfiguration.accelerator.value ||
    byId('gfx-override').value !== serverConfiguration.gfx_override
  );
}
byId('run-accelerator').addEventListener('click', async () => {
  const button = byId('run-accelerator');
  const status = byId('accelerator-status');
  if (serverConfigurationDirty) {
    status.textContent = 'Save your other Server changes before running setup.';
    return;
  }
  const accelerator = byId('accelerator-choice').value;
  const gfxOverride = byId('gfx-override').value.trim();
  if (!serverConfiguration.accelerator_choices.includes(accelerator)) {
    status.textContent = 'Select a build available on this computer.';
    return;
  }
  if (gfxOverride && gfxOverride !== serverConfiguration.gfx_override && !['rocm', 'auto'].includes(accelerator)) {
    status.textContent = 'Select ROCm or Auto to set a new GPU override.';
    return;
  }
  const warning = gfxOverride
    ? ' HSA_OVERRIDE_GFX_VERSION will be set. An incompatible GPU target can crash workers or give incorrect results.'
    : '';
  if (!confirm(`Restart the Server and run ${accelerator} setup? This interrupts active jobs and may download several GB.${warning}`)) return;
  try {
    button.disabled = true;
    status.textContent = 'Restarting the local Server…';
    const saved = await invoke('setup_accelerator', { revision: serverConfiguration.revision, accelerator, gfxOverride });
    renderServerConfiguration(saved);
    status.textContent = 'Setup requested. Check Server status and logs for the result.';
  } catch (error) {
    status.textContent = String(error);
  } finally { button.disabled = false; }
});
byId('save-server-configuration').addEventListener('click', async () => {
  const button = byId('save-server-configuration');
  // Accelerator setup has its own confirmation. Preserve an unsaved draft.
  const draft = acceleratorEdited() ? [byId('accelerator-choice').value, byId('gfx-override').value] : null;
  if (!validatePortConflict()) {
    byId(lastEditedPort).focus();
    return;
  }
  try {
    button.disabled = true; button.textContent = 'Saving and restarting…';
    const saved = await invoke('set_server_configuration', { configuration: readServerConfiguration() });
    renderServerConfiguration(saved);
    if (draft) [byId('accelerator-choice').value, byId('gfx-override').value] = draft;
    byId('server-configuration-status').textContent = draft
      ? 'Server restarting. Accelerator changes still need Save and run setup.'
      : 'Configuration saved. Server is restarting.';
  } catch (error) { fail(error); }
  finally { button.disabled = !validatePortConflict(); button.textContent = 'Save and restart Server'; }
});
byId('apply-search-cache-size').addEventListener('click', async () => {
  const button = byId('apply-search-cache-size');
  try {
    const size = positiveInteger('search-cache-size', 'Result cache memory', 0, 65536);
    button.disabled = true; button.textContent = 'Applying…';
    // The command succeeds whenever the size was persisted, even if the
    // running Server could not apply it (reported via applied/apply_error).
    const { configuration: saved, applied, apply_error } = await invoke('set_search_cache_size', { sizeMb: size });
    // Update in place so other unsaved edits in the form survive; the
    // revision must track the on-disk file or the next full save is refused.
    if (serverConfiguration) {
      serverConfiguration.revision = saved.revision;
      serverConfiguration.search_cache = saved.search_cache;
    }
    byId('search-cache-size').value = saved.search_cache.size_mb.value;
    renderSource('search-cache-size-source', saved.search_cache.size_mb);
    if (applied) searchCacheStatus('Cache size saved and applied to the running Server.', true);
    else if (apply_error) searchCacheStatus(`The size was saved, but applying it to the running Server failed: ${apply_error}. It takes effect at the next restart.`, false);
    else searchCacheStatus('Cache size saved. It takes effect when the Server starts.', true);
    await refreshSearchCacheStats();
  } catch (error) { searchCacheStatus(String(error), false); }
  finally { button.disabled = false; button.textContent = 'Apply now'; }
});
byId('clear-search-cache').addEventListener('click', async () => {
  try {
    renderSearchCacheStats(await invoke('clear_search_result_cache'));
    searchCacheStatus('Search result cache cleared.', true);
  } catch (error) { searchCacheStatus(String(error), false); }
});
function shareCacheStatus(message, ok) {
  const status = byId('share-cache-status');
  status.textContent = message;
  status.className = ok ? 'command-status success' : 'command-status inline-error';
}
byId('apply-share-cache-size').addEventListener('click', async () => {
  const button = byId('apply-share-cache-size');
  try {
    const size = positiveInteger('share-cache-size', 'Share cache limit', 0, 1048576);
    // Matches the backend's clamp: 0 disables caching, anything else must be
    // large enough to hold a file long enough to paste it.
    if (size !== 0 && size < 64) throw new Error('Share cache limit must be 0 (disabled) or at least 64 MB.');
    button.disabled = true; button.textContent = 'Applying…';
    await invoke('set_share_cache_max_bytes', { sizeMb: size });
    shareCacheStatus(size === 0 ? 'Share caching disabled; unmapped copies fall back to a download.' : 'Share cache limit saved. Files beyond the new limit were removed.', true);
  } catch (error) { shareCacheStatus(String(error), false); }
  finally { button.disabled = false; button.textContent = 'Apply now'; }
});
byId('clear-share-cache').addEventListener('click', async () => {
  const button = byId('clear-share-cache');
  try {
    button.disabled = true;
    shareCacheStatus(await invoke('clear_share_cache'), true);
  } catch (error) { shareCacheStatus(String(error), false); }
  finally { button.disabled = false; }
});
byId('save-file-commands').addEventListener('click', async () => { try { await invoke('set_file_action_commands', { commands: readCommands(byId('file-commands')) }); byId('file-command-status').textContent = 'File-opening settings saved.'; } catch (error) { fail(error); } });
window.__TAURI__?.event?.listen('desktop-state', refresh);
window.__TAURI__?.event?.listen('desktop-update-state', (event) => showUpdate(event.payload));
window.__TAURI__?.event?.listen('desktop-show-setting', (event) => showSetting(event.payload));
refresh().then(() => showSetting(location.hash.slice(1)));
setInterval(refresh, 3000);
