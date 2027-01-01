import { DEFAULT_SETTINGS, getConfigPath, getSettings, updateSettings } from '../config/store.js';
import { ask, askNumber, confirm, waitForEnter } from '../ui/prompt.js';
import { c, printSection, success } from '../ui/terminal.js';

export async function configMenu() {
  while (true) {
    printSection('9. Configuration');
    const s = await getSettings();

    console.log(c.dim(`Config file: ${getConfigPath()}\n`));
    console.log(`1. Default Consumer Fetch Limit : ${c.cyan(s.defaultFetchLimit)}`);
    console.log(`2. Monitor Refresh Interval (ms): ${c.cyan(s.monitorIntervalMs)}`);
    console.log(`3. Pretty-Print JSON Payloads   : ${c.cyan(s.prettyPrintJson)}`);
    console.log(`4. Show Internal Topics (__)    : ${c.cyan(s.showInternalTopics)}`);
    console.log(`5. Timestamp Format             : ${c.cyan(s.timestampFormat)}`);
    console.log('6. Reset settings to defaults');
    console.log('0. Back\n');

    const choice = await ask('Select setting to change', '0');
    if (choice === '0') return;

    if (choice === '1') {
      const val = await askNumber('Default fetch limit', s.defaultFetchLimit, { min: 1, max: 5000 });
      await updateSettings({ defaultFetchLimit: val });
      success('Updated default fetch limit.');
    } else if (choice === '2') {
      const val = await askNumber('Monitor refresh interval (ms)', s.monitorIntervalMs, { min: 1000, max: 60000 });
      await updateSettings({ monitorIntervalMs: val });
      success('Updated monitor refresh interval.');
    } else if (choice === '3') {
      await updateSettings({ prettyPrintJson: !s.prettyPrintJson });
      success(`Pretty-print JSON is now ${!s.prettyPrintJson}.`);
    } else if (choice === '4') {
      await updateSettings({ showInternalTopics: !s.showInternalTopics });
      success(`Show internal topics is now ${!s.showInternalTopics}.`);
    } else if (choice === '5') {
      const fmt = await ask('Timestamp format (local | iso | epoch)', s.timestampFormat);
      if (['local', 'iso', 'epoch'].includes(fmt)) {
        await updateSettings({ timestampFormat: fmt });
        success(`Timestamp format set to "${fmt}".`);
      }
    } else if (choice === '6') {
      if (await confirm('Reset all settings to defaults?', false)) {
        await updateSettings(DEFAULT_SETTINGS);
        success('Settings reset to defaults.');
      }
    }

    await waitForEnter();
  }
}

