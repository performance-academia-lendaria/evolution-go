import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright-core';

const assets = process.env.MANAGER_DIST ?? fileURLToPath(new URL('../../manager/dist/', import.meta.url));
const instance = {
  id: '0e43b48d-c2e3-4487-a936-1a4255119c6a',
  name: 'teste-manager',
  token: 'instance-fixture-key',
  connected: false,
};
const other = { ...instance, id: 'b1ccfca5-b956-46db-806c-e9d0a680b7f2', name: 'outro-teste-manager' };
const operationId = '10a4b179-971f-4d32-8a45-eb3ed8c3d5a1';
const location = `/instance/qr-delete/${instance.id}/${operationId}`;
const pending = { data: { outcome: 'unlink-pending', unlinkPending: true, operationId } };
const completed = { data: { outcome: 'deleted', unlinkPending: false } };
let browser;

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

before(async () => {
  browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
});
after(async () => {
  await browser?.close();
});

async function openManager(testContext, { initialDelete = 'pending', apiPrefix = '', qrData, qrFailureStatus = 404, instances = [instance] } = {}) {
  const requests = [];
  const deleted = new Set();
  const online = new Set();
  let receiptStatus = 202;
  const server = createServer(async (request, response) => {
    const urlPath = new URL(request.url, 'http://fixture').pathname;
    const path = apiPrefix && urlPath.startsWith(`${apiPrefix}/`) ? urlPath.slice(apiPrefix.length) : urlPath;
    if (path.startsWith('/manager/') || path.startsWith('/assets/')) {
      const file = path.startsWith('/assets/') ? path : 'index.html';
      const contentType = file.endsWith('.css') ? 'text/css' : file.endsWith('.js') ? 'text/javascript' : 'text/html';
      try {
        response.writeHead(200, { 'Content-Type': contentType });
        response.end(await readFile(join(assets, file)));
      } catch {
        response.destroy();
      }
      return;
    }
    requests.push({ method: request.method, path: urlPath });
    const json = (status, body, headers) => {
      response.writeHead(status, { 'Content-Type': 'application/json', ...headers });
      response.end(JSON.stringify(body));
    };
    if (path === '/license/status') return json(200, { status: 'active' });
    if (path === '/instance/all') return json(200, { message: 'success', data: instances
      .filter((item) => !deleted.has(item.id))
      .map((item) => online.has(item.id) ? { ...item, connected: true } : item) });
    const selected = instances.find((item) => path === `/instance/info/${item.id}` || path === `/instance/delete/${item.id}`);
    if (selected && path.startsWith('/instance/info/') && !deleted.has(selected.id)) return json(200, { message: 'success', data: selected });
    if (path === '/instance/connect') return json(200, { message: 'success', data: {} });
    if (path === '/instance/logout' && request.method === 'DELETE') {
      if (new URL(request.url, 'http://fixture').searchParams.get('resetRejectedPairing') !== 'true') {
        return json(409, { error: 'É preciso confirmar o novo pareamento' });
      }
      return json(200, { message: 'success' });
    }
    if (path === '/instance/pair') return json(200, { message: 'success', data: { PairingCode: 'ABCD-1234' } });
    if (path === '/instance/qr' && qrData) {
      const reads = requests.filter(({ path }) => path === '/instance/qr').length;
      const data = typeof qrData === 'function' ? qrData(reads) : qrData;
      return data ? json(200, { message: 'success', data }) : json(qrFailureStatus, { error: 'QR Code indisponível' });
    }
    if (selected && path.startsWith('/instance/delete/') && request.method === 'DELETE') {
      if (initialDelete === 'rejected') return json(405, { error: 'Exclusão rejeitada' });
      deleted.add(selected.id);
      if (initialDelete === 'legacy') return json(200, { message: 'success' });
      if (initialDelete === 'needs-review') {
        return json(202, { data: { ...pending.data, unlinkReconciliationRequired: true } }, { Location: location });
      }
      if (initialDelete === 'malformed') return json(202, pending, { Location: 'https://unrelated.invalid/receipt' });
      if (initialDelete === 'no-location') return json(202, pending);
      if (initialDelete === 'relative') {
        if (new URL(request.url, 'http://fixture').searchParams.get('receiptLocation') !== 'relative')
          return json(400, { error: 'Preferência de recibo ausente' });
        return json(202, pending, { Location: `../qr-delete/${selected.id}/${operationId}` });
      }
      if (initialDelete === 'absolute') return json(202, pending, { Location: `${origin}${location}` });
      return json(202, pending, { Location: `${apiPrefix}/instance/qr-delete/${selected.id}/${operationId}` });
    }
    if (path === location && request.method === 'GET') {
      if (receiptStatus === 502) return json(502, { error: 'Recibo temporariamente indisponível' });
      return json(receiptStatus, receiptStatus === 200 ? completed : pending);
    }
    return json(404, { error: 'Rota inexistente' });
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  testContext.after(() => new Promise((resolve) => server.close(resolve)));
  const origin = `http://127.0.0.1:${server.address().port}`;
  const context = await browser.newContext();
  testContext.after(() => context.close());
  await context.route('**/*', (route) => {
    if (new URL(route.request().url()).origin === origin) return route.continue();
    return route.abort();
  });
  await context.addInitScript((apiUrl) => {
    localStorage.setItem('evolution-auth', JSON.stringify({
      state: { apiUrl, apiKey: 'manager-fixture-key', isAuthenticated: true, licenseState: 'licensed' },
      version: 0,
    }));
  }, `${origin}${apiPrefix}`);
  context.setDefaultTimeout(6000);
  return {
    origin, context, page: await context.newPage(), requests,
    setReceiptStatus: (status) => { receiptStatus = status; },
    connectFixture: () => online.add(instance.id),
    restoreInstances: () => { deleted.clear(); receiptStatus = 202; },
  };
}

async function prepareDelete(page, target = instance) {
  const heading = page.getByRole('heading', { name: target.name, exact: true });
  await heading.waitFor();
  await page.locator('div.group').filter({ has: heading }).getByRole('button', { name: 'Remover instância' }).click();
  await page.getByPlaceholder(target.name).fill(target.name);
  return page.getByRole('dialog').getByRole('button', { name: 'Remover Instância', exact: true });
}

async function deleteFromList(page, origin, target = instance) {
  await page.goto(`${origin}/manager/instances`);
  await (await prepareDelete(page, target)).click();
}

for (const settings of [false, true]) {
  test(`retains an HTTP 202 deletion receipt from ${settings ? 'settings' : 'the instance list'}`, async (t) => {
    const { origin, page, requests, setReceiptStatus } = await openManager(t, {
      initialDelete: settings ? 'no-location' : 'pending',
    });
    if (settings) {
      await page.goto(`${origin}/manager/instances/${instance.id}/settings`);
      page.once('dialog', (dialog) => dialog.accept());
      await page.getByRole('button', { name: 'Deletar', exact: true }).click();
    } else {
      await deleteFromList(page, origin);
    }

    const receipt = page.getByRole('list', { name: 'Exclusões pendentes' });
    const check = receipt.getByRole('button', { name: 'Verificar desvinculação' });
    await receipt.getByText('Desvinculação pendente', { exact: true }).waitFor();
    assert.equal(await page.getByText(/removida com sucesso|deletada!/).count(), 0);
    await page.reload();
    await receipt.getByText(instance.name, { exact: true }).waitFor();

    setReceiptStatus(502);
    await check.click();
    await page.getByText('Recibo temporariamente indisponível', { exact: true }).waitFor();
    await receipt.getByText('Desvinculação pendente', { exact: true }).waitFor();

    setReceiptStatus(202);
    await check.click();
    await page.getByText('O aparelho ainda está sendo desvinculado.', { exact: true }).waitFor();
    assert.equal(await page.getByText(/removida com sucesso|deletada!/).count(), 0);

    setReceiptStatus(200);
    await check.click();
    await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
    await receipt.waitFor({ state: 'hidden' });
    await page.reload();
    await page.getByText('Nenhuma instância encontrada', { exact: true }).waitFor();
    assert.equal(await receipt.count(), 0);
    assert.equal(requests.filter(({ method }) => method === 'DELETE').length, 1);
    assert.equal(requests.filter(({ path, method }) => path === location && method === 'GET').length, 3);
  });
}

test('accepts a completed deletion from the previous server', async (t) => {
  const { origin, page, requests } = await openManager(t, { initialDelete: 'legacy' });
  await deleteFromList(page, origin);
  await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
  assert.equal(await page.getByRole('list', { name: 'Exclusões pendentes' }).count(), 0);
  assert.equal(requests.filter(({ path }) => path === location).length, 0);
});

test('accepts a receipt address on the configured server', async (t) => {
  const { origin, page, requests } = await openManager(t, { initialDelete: 'absolute' });
  await deleteFromList(page, origin);
  await page.getByRole('button', { name: 'Verificar desvinculação' }).click();
  await page.getByText('O aparelho ainda está sendo desvinculado.', { exact: true }).waitFor();
  assert.equal(requests.filter(({ path, method }) => path === location && method === 'GET').length, 1);
});

test('still tracks an accepted deletion after closing and reopening the Manager', async (t) => {
  const { origin, context, page } = await openManager(t);
  await deleteFromList(page, origin);
  await page.getByText('Desvinculação pendente', { exact: true }).waitFor();
  await page.close();
  const reopened = await context.newPage();
  await reopened.goto(`${origin}/manager/instances`);
  await reopened.getByRole('list', { name: 'Exclusões pendentes' }).getByText(instance.name, { exact: true }).waitFor();
});

test('retains both receipts when deleting instances from separate tabs', async (t) => {
  const { origin, context, page } = await openManager(t, { instances: [instance, other] });
  const second = await context.newPage();
  await Promise.all([deleteFromList(page, origin), deleteFromList(second, origin, other)]);
  for (const tab of [page, second]) {
    const receipts = tab.getByRole('list', { name: 'Exclusões pendentes' });
    await receipts.getByText(instance.name, { exact: true }).waitFor();
    await receipts.getByText(other.name, { exact: true }).waitFor();
  }
  await Promise.all([page.close(), second.close()]);
  const reopened = await context.newPage();
  await reopened.goto(`${origin}/manager/instances`);
  await reopened.getByRole('list', { name: 'Exclusões pendentes' }).getByText(other.name, { exact: true }).waitFor();
  assert.equal(await reopened.getByRole('list', { name: 'Exclusões pendentes' }).getByRole('listitem').count(), 2);
});

test('accepts an origin-relative receipt address behind an API path prefix', async (t) => {
  const apiPrefix = '/evolution';
  const { origin, page, requests } = await openManager(t, { apiPrefix });
  await deleteFromList(page, origin);
  await page.getByRole('button', { name: 'Verificar desvinculação' }).click();
  await page.getByText('O aparelho ainda está sendo desvinculado.', { exact: true }).waitFor();
  assert.equal(requests.filter(({ path }) => path === `${apiPrefix}${location}`).length, 1);
});

test('follows a request-relative receipt under an API path prefix', async (t) => {
  const { origin, page, requests } = await openManager(t, { initialDelete: 'relative', apiPrefix: '/evo' });
  await page.goto(`${origin}/manager/instances`);
  await (await prepareDelete(page)).click();
  await Promise.all([
    page.waitForResponse((response) => new URL(response.url()).pathname === `/evo${location}`),
    page.getByRole('button', { name: 'Verificar desvinculação' }).click(),
  ]);
  assert.ok(requests.some(({ path }) => path === `/evo${location}`));
});

test('keeps the instance list steady during a background fetch', async (t) => {
  const { origin, page } = await openManager(t);
  await page.clock.install();
  await page.goto(`${origin}/manager/instances`);
  const heading = page.getByRole('heading', { name: instance.name });
  await heading.waitFor();
  const { promise: release, resolve: finish } = deferred();
  t.after(finish);
  await page.route('**/instance/all', async (route) => {
    await release;
    await route.continue();
  });
  const request = page.waitForRequest((request) => new URL(request.url()).pathname === '/instance/all');
  await page.clock.fastForward(5100);
  await request;
  assert.ok(await heading.isVisible());
  finish();
});

test('does not restore a confirmed receipt when another tab receives a delayed 202', async (t) => {
  const { origin, context, page, setReceiptStatus } = await openManager(t);
  const second = await context.newPage();
  const url = `${origin}/manager/instances`;
  await Promise.all([page.goto(url), second.goto(url)]);
  const [firstDelete, secondDelete] = await Promise.all([prepareDelete(page), prepareDelete(second)]);
  const { promise: captured, resolve: capture } = deferred();
  const { promise: release, resolve: send } = deferred();
  t.after(send);
  await second.route('**/instance/delete/*', async (route) => {
    const response = await route.fetch();
    capture();
    await release;
    await route.fulfill({ response });
  });
  await secondDelete.click();
  await captured;
  await firstDelete.click();
  setReceiptStatus(200);
  await page.getByRole('button', { name: 'Verificar desvinculação' }).click();
  await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
  send();
  await second.getByRole('dialog').waitFor({ state: 'hidden' });
  await second.reload();
  await second.getByText('Nenhuma instância encontrada', { exact: true }).waitFor();
  assert.equal(await second.getByRole('list', { name: 'Exclusões pendentes' }).count(), 0);
});

test('recovers a committed deletion after losing the response and reopening the tab', async (t) => {
  const { origin, context, page, requests } = await openManager(t);
  await page.route('**/instance/delete/*', async (route) => {
    await route.fetch();
    await route.abort('failed');
  });
  await deleteFromList(page, origin);
  await page.getByText(/Erro de conexão/).waitFor();
  await page.close();
  const reopened = await context.newPage();
  await reopened.goto(`${origin}/manager/instances`);
  await reopened.getByRole('button', { name: 'Retomar exclusão' }).click();
  await reopened.getByText('Desvinculação pendente', { exact: true }).waitFor();
  assert.equal(requests.filter(({ method }) => method === 'DELETE').length, 2);
});

test('dismisses a stranded unconfirmed attempt without sending a delete', async (t) => {
  const { origin, context, page, requests } = await openManager(t);
  await page.goto(`${origin}/manager/instances`);
  await page.evaluate(({ apiUrl, instanceId, instanceName }) => {
    const submissionId = 'fixture-stranded';
    const address = `${encodeURIComponent(apiUrl)}:${encodeURIComponent(instanceId)}`;
    localStorage.setItem(`evolution-instance-deletion:${address}:${submissionId}`, JSON.stringify({
      apiUrl, instanceId, instanceName, submissionId, startedAt: Date.now(),
    }));
  }, { apiUrl: origin, instanceId: instance.id, instanceName: instance.name });
  await page.reload();
  page.once('dialog', (dialog) => dialog.accept());
  await page.getByRole('button', { name: 'Ocultar nesta aba' }).click();
  await page.getByRole('list', { name: 'Exclusões pendentes' }).waitFor({ state: 'hidden' });
  assert.equal(requests.some(({ method, path }) => method === 'DELETE' && path.includes('/instance/delete/')), false);
  await page.getByRole('heading', { name: instance.name, exact: true }).waitFor();

  await page.reload();
  await page.getByRole('heading', { name: instance.name, exact: true }).waitFor();
  assert.equal(await page.getByRole('list', { name: 'Exclusões pendentes' }).count(), 0);

  await page.getByRole('link', { name: 'Dashboard', exact: true }).click();
  await page.waitForURL(`${origin}/manager`);
  await page.getByRole('link', { name: 'Instâncias', exact: true }).click();
  await page.waitForURL(`${origin}/manager/instances`);
  await page.waitForFunction(() => history.state?.hiddenDeletions?.length === 1);
  await page.reload();
  await page.getByRole('heading', { name: instance.name, exact: true }).waitFor();
  assert.equal(await page.getByRole('list', { name: 'Exclusões pendentes' }).count(), 0);

  await context.route('**/assets/*.js', (route) => route.abort(), { times: 1 });
  const opened = page.waitForEvent('popup');
  await page.evaluate(() => window.open(location.href, '_blank'));
  const otherTab = await opened;
  await otherTab.waitForLoadState('load');
  await otherTab.reload();
  await otherTab.getByRole('button', { name: 'Retomar exclusão' }).waitFor();
});

test('reuses the durable recovery entry after multiple lost replies', async (t) => {
  const { origin, page, requests } = await openManager(t);
  await page.addInitScript(() => {
    const setItem = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      if (key.startsWith('evolution-instance-deletion:') && this.getItem(key) === null &&
          Object.keys(this).some((item) => item.startsWith('evolution-instance-deletion:'))) {
        throw new DOMException('Storage quota exceeded', 'QuotaExceededError');
      }
      return setItem.call(this, key, value);
    };
  });
  const loseResponse = async (route) => { await route.fetch(); await route.abort('failed'); };
  await page.route('**/instance/delete/*', loseResponse);
  await deleteFromList(page, origin);
  await page.getByText(/Erro de conexão/).waitFor();
  await page.reload();
  const retry = page.getByRole('button', { name: 'Retomar exclusão' });
  await retry.click();
  await page.getByText(/Erro de conexão/).waitFor();
  await page.unroute('**/instance/delete/*', loseResponse);
  await retry.click();
  await page.getByText('Desvinculação pendente', { exact: true }).waitFor();
  assert.equal(requests.filter(({ method }) => method === 'DELETE').length, 3);
});

test('shows when the server requires reconciliation before unlinking', async (t) => {
  const { origin, page } = await openManager(t, { initialDelete: 'needs-review' });
  await deleteFromList(page, origin);
  await page.getByText('Desvinculação requer revisão', { exact: true }).waitFor();
  assert.equal(await page.getByText('Desvinculação pendente', { exact: true }).count(), 0);
});

test('tracks a new unlink after the same instance returns in a server restore', async (t) => {
  const { origin, page, setReceiptStatus, restoreInstances } = await openManager(t);
  await deleteFromList(page, origin);
  setReceiptStatus(200);
  await page.getByRole('button', { name: 'Verificar desvinculação' }).click();
  await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
  restoreInstances();
  await deleteFromList(page, origin);
  await page.getByText('Desvinculação pendente', { exact: true }).waitFor();
  assert.equal(await page.getByText(/removida com sucesso/).count(), 0);
});

test('does not retain an attempt that the server definitively rejected', async (t) => {
  const { origin, page } = await openManager(t, { initialDelete: 'rejected' });
  await deleteFromList(page, origin);
  await page.getByText('Exclusão rejeitada', { exact: true }).waitFor();
  await page.reload();
  await page.getByRole('heading', { name: instance.name }).waitFor();
  assert.equal(await page.getByRole('list', { name: 'Exclusões pendentes' }).count(), 0);
  assert.ok(await page.getByRole('button', { name: 'Remover instância' }).isEnabled());
});

test('keeps the recovery attempt when a different tab rejects its request', async (t) => {
  const { origin, context, page } = await openManager(t);
  const { promise: capturedFirst, resolve: captureFirst } = deferred();
  const { promise: releaseFirst, resolve: rejectFirst } = deferred();
  t.after(rejectFirst);
  await page.route('**/instance/delete/*', async (route) => {
    captureFirst();
    await releaseFirst;
    await route.fulfill({ status: 405, json: { error: 'Exclusão rejeitada' } });
  });
  await deleteFromList(page, origin);
  await capturedFirst;
  const second = await context.newPage();
  const { promise: capturedSecond, resolve: captureSecond } = deferred();
  const { promise: releaseSecond, resolve: loseReply } = deferred();
  t.after(loseReply);
  await second.route('**/instance/delete/*', async (route) => {
    await route.fetch();
    captureSecond();
    await releaseSecond;
    await route.abort('failed');
  });
  await second.goto(`${origin}/manager/instances`);
  await second.getByRole('button', { name: 'Retomar exclusão' }).click();
  await capturedSecond;
  rejectFirst();
  await page.getByText('Exclusão rejeitada', { exact: true }).waitFor();
  loseReply();
  await second.getByText(/Erro de conexão/).waitFor();
  await second.reload();
  await second.getByRole('button', { name: 'Retomar exclusão' }).waitFor();
});

test('clears the pending entry when both tabs receive definitive rejections', async (t) => {
  const { origin, context, page } = await openManager(t);
  const { promise: entered, resolve: enter } = deferred();
  const { promise: release, resolve: reject } = deferred();
  t.after(reject);
  await page.route('**/instance/delete/*', async (route) => {
    enter();
    await release;
    await route.fulfill({ status: 405, json: { error: 'Exclusão rejeitada' } });
  });
  await deleteFromList(page, origin);
  await entered;
  const second = await context.newPage();
  await second.route('**/instance/delete/*', (route) => route.fulfill({ status: 405, json: { error: 'Exclusão rejeitada' } }));
  await second.goto(`${origin}/manager/instances`);
  await second.getByRole('button', { name: 'Retomar exclusão' }).click();
  await second.getByText('Exclusão rejeitada', { exact: true }).waitFor();
  reject();
  await page.getByText('Exclusão rejeitada', { exact: true }).waitFor();
  await second.reload();
  await second.getByRole('heading', { name: instance.name }).waitFor();
  assert.equal(await second.getByRole('list', { name: 'Exclusões pendentes' }).count(), 0);
});

test('checks an in-memory receipt if another tab hides the attempt during a quota error', async (t) => {
  const { origin, context, page, requests, setReceiptStatus } = await openManager(t);
  await page.addInitScript(() => {
    const setItem = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      if (key.startsWith('evolution-instance-deletion:') && JSON.parse(value).operationId) {
        throw new DOMException('Storage quota exceeded', 'QuotaExceededError');
      }
      return setItem.call(this, key, value);
    };
  });
  await deleteFromList(page, origin);
  const verify = page.getByRole('button', { name: 'Verificar desvinculação' });
  await verify.waitFor();
  const second = await context.newPage();
  await second.goto(`${origin}/manager/instances`);
  second.once('dialog', (dialog) => dialog.accept());
  await second.getByRole('button', { name: 'Ocultar nesta aba' }).click();
  await second.getByRole('list', { name: 'Exclusões pendentes' }).waitFor({ state: 'hidden' });
  setReceiptStatus(200);
  await verify.click();
  await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
  assert.equal(requests.filter(({ method }) => method === 'DELETE').length, 1);
  assert.equal(requests.filter(({ method, path }) => method === 'GET' && path === location).length, 1);
});

test('keeps an in-memory receipt when another tab also retries the same attempt', { timeout: 20_000 }, async (t) => {
  const { origin, context, page, setReceiptStatus } = await openManager(t);
  await page.addInitScript(() => {
    const setItem = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      if (key.startsWith('evolution-instance-deletion:') && JSON.parse(value).operationId) {
        throw new DOMException('Storage quota exceeded', 'QuotaExceededError');
      }
      return setItem.call(this, key, value);
    };
  });
  const deletePath = '**/instance/delete/*';
  const loseResponse = async (route) => { await route.fetch(); await route.abort('failed'); };
  await page.route(deletePath, loseResponse);
  await deleteFromList(page, origin);
  await page.getByText(/Erro de conexão/).waitFor();
  await page.getByRole('button', { name: 'Cancelar' }).click();
  await page.unroute(deletePath, loseResponse);

  const second = await context.newPage();
  const { promise: sent, resolve: markSent } = deferred();
  const { promise: released, resolve: release } = deferred();
  t.after(release);
  await second.route(deletePath, async (route) => {
    await route.fetch();
    markSent();
    await released;
    await route.abort('failed');
  });
  await second.goto(`${origin}/manager/instances`);
  await second.getByRole('button', { name: 'Retomar exclusão' }).click();
  await sent;
  await page.getByRole('button', { name: 'Retomar exclusão' }).click();
  const verify = page.getByRole('button', { name: 'Verificar desvinculação' });
  await verify.waitFor();

  release();
  await second.getByText(/Erro de conexão/).waitFor();
  setReceiptStatus(200);
  await verify.click();
  await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
});

test('removes a completed receipt even if browser storage rejects the completion marker', async (t) => {
  const { origin, context, page, setReceiptStatus } = await openManager(t);
  await deleteFromList(page, origin);
  await page.getByText('Desvinculação pendente', { exact: true }).waitFor();
  const observer = await context.newPage();
  await observer.goto(`${origin}/manager/instances`);
  await observer.getByText('Desvinculação pendente', { exact: true }).waitFor();
  await page.evaluate(() => {
    const setItem = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      if (key.startsWith('evolution-instance-deletion-completed:')) {
        throw new DOMException('Storage quota exceeded', 'QuotaExceededError');
      }
      return setItem.call(this, key, value);
    };
  });
  setReceiptStatus(200);
  await page.getByRole('button', { name: 'Verificar desvinculação' }).click();
  await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
  await observer.getByRole('list', { name: 'Exclusões pendentes' }).waitFor({ state: 'hidden' });
  await page.reload();
  await page.getByText('Nenhuma instância encontrada', { exact: true }).waitFor();
  assert.equal(await page.getByRole('list', { name: 'Exclusões pendentes' }).count(), 0);
});

test('ignores a background list snapshot taken before confirmed deletion', async (t) => {
  const { origin, page } = await openManager(t, { initialDelete: 'legacy' });
  await page.clock.install();
  await page.goto(`${origin}/manager/instances`);
  const action = await prepareDelete(page);
  const { promise: captured, resolve: capture } = deferred();
  const { promise: release, resolve: send } = deferred();
  t.after(send);
  await page.route('**/instance/all', async (route) => {
    const response = await route.fetch();
    capture();
    await release;
    await route.fulfill({ response });
  });
  await page.clock.fastForward(5100);
  await captured;
  await action.click();
  await page.getByText(`Instância ${instance.name} removida com sucesso!`, { exact: true }).waitFor();
  const background = page.waitForResponse((response) => new URL(response.url()).pathname === '/instance/all');
  send();
  await (await background).finished();
  await assert.rejects(page.getByRole('heading', { name: instance.name }).waitFor({ timeout: 900 }), { name: 'TimeoutError' });
});

test('rejects an unexpected receipt address without reporting success', async (t) => {
  const { origin, page, requests } = await openManager(t, { initialDelete: 'malformed' });
  await deleteFromList(page, origin);
  await page.getByText('O endereço do recibo da exclusão é inválido.', { exact: true }).waitFor();
  assert.equal(await page.getByText(/removida com sucesso|deletada!/).count(), 0);
  assert.equal(requests.filter(({ path }) => path === location).length, 0);
});

async function openPairing(page, origin, phone) {
  await page.goto(`${origin}/manager/instances`);
  await page.getByRole('button', { name: 'Conectar', exact: true }).click();
  if (phone) await page.getByLabel('Telefone para Pairing Code (opcional)').fill(phone);
  await page.locator('form').getByRole('button', { name: 'Conectar', exact: true }).click();
}

test('resets a rejected pairing only after confirmation and preserves the instance', async (t) => {
  const { origin, page, requests } = await openManager(t, {
    instances: [{ ...instance, disconnect_reason: '403: primary device was logged out' }],
    qrData: { qrcode: 'data:image/png;base64,YQ==' },
  });
  await page.goto(`${origin}/manager/instances`);
  await page.getByRole('button', { name: 'Conectar', exact: true }).click();
  const reset = page.getByRole('button', { name: 'Refazer pareamento' });
  page.once('dialog', (dialog) => dialog.dismiss());
  await reset.click();
  assert.equal(requests.some(({ path }) => path === '/instance/logout'), false);
  page.once('dialog', (dialog) => dialog.accept());
  await reset.click();
  await page.getByRole('button', { name: 'Atualizar QR Code' }).waitFor();
  assert.deepEqual(requests.filter(({ path }) => ['/instance/logout', '/instance/connect', '/instance/qr'].includes(path)), [
    { method: 'DELETE', path: '/instance/logout' },
    { method: 'GET', path: '/instance/qr' },
  ]);
});

test('does not offer a passkey after a response takes longer than the remaining lifetime', async (t) => {
  const proof = Buffer.from(JSON.stringify({ t: 'fixture-only', b: 'https://pairing.example.test' })).toString('base64url');
  const { origin, page, context } = await openManager(t, {
    qrData: {
      passkeyStage: 'challenge', passkeyOpenUrl: `https://web.whatsapp.com/#wapk=${proof}`,
      passkeyExpiresInMs: 60_000,
    },
  });
  await page.clock.install();
  await context.route('**/instance/qr', async (route) => {
    const reply = await route.fetch();
    await page.clock.fastForward(61_000);
    await route.fulfill({ response: reply });
  }, { times: 1 });
  await openPairing(page, origin);
  await page.getByText('A chave de acesso expirou. Atualize para tentar novamente.', { exact: true }).waitFor();
  assert.equal(await page.getByRole('button', { name: 'Abrir WhatsApp Web' }).count(), 0);
});

test('retains passkey pairing in the source build', async (t) => {
  const proof = Buffer.from(JSON.stringify({ t: 'fixture-only', b: 'https://pairing.example.test' })).toString('base64url');
  const { origin, page } = await openManager(t, {
    qrData: { passkeyStage: 'challenge', passkeyOpenUrl: `https://web.whatsapp.com/#wapk=${proof}`, passkeyCode: '123456' },
  });
  await openPairing(page, origin);
  const passkey = page.getByRole('dialog', { name: 'Chave de acesso (passkey)' });
  await passkey.getByText('123456', { exact: true }).waitFor();
  assert.ok(await passkey.getByRole('button', { name: 'Abrir WhatsApp Web' }).isEnabled());
});

test('keeps an active passkey visible through a temporary server error', async (t) => {
  const proof = Buffer.from(JSON.stringify({ t: 'fixture-only', b: 'https://pairing.example.test' })).toString('base64url');
  const { origin, page, requests } = await openManager(t, {
    qrFailureStatus: 502,
    qrData: (reads) => reads === 1 ? {
      passkeyStage: 'challenge', passkeyOpenUrl: `https://web.whatsapp.com/#wapk=${proof}`, passkeyCode: '123456',
      passkeyExpiresInMs: 90_000,
    } : undefined,
  });
  await page.clock.install();
  await openPairing(page, origin);
  const passkey = page.getByRole('dialog', { name: 'Chave de acesso (passkey)' });
  await passkey.getByText('123456', { exact: true }).waitFor();
  const failed = page.waitForResponse((response) => new URL(response.url()).pathname === '/instance/qr' && response.status() === 502);
  await page.clock.fastForward(10_500);
  await (await failed).finished();
  await assert.rejects(page.getByText('Aguardando QR Code...', { exact: true }).waitFor({ timeout: 900 }), { name: 'TimeoutError' });
  assert.ok(await passkey.getByRole('button', { name: 'Abrir WhatsApp Web' }).isEnabled());
  assert.equal(requests.filter(({ path }) => path === '/instance/qr').length, 2);
  await page.clock.fastForward(31_000);
  await assert.rejects(page.getByText('Não foi possível atualizar a chave de acesso.', { exact: true }).waitFor({ timeout: 700 }), { name: 'TimeoutError' });
  assert.ok(await passkey.getByRole('button', { name: 'Abrir WhatsApp Web' }).isEnabled());
  await page.clock.fastForward(60_000);
  await page.getByText('Não foi possível atualizar a chave de acesso.', { exact: true }).waitFor();
  assert.equal(await passkey.getByRole('button', { name: 'Abrir WhatsApp Web' }).count(), 0);
});

test('hides the expired passkey while the next refresh is still waiting', { timeout: 20_000 }, async (t) => {
  const proof = Buffer.from(JSON.stringify({ t: 'fixture-only', b: 'https://pairing.example.test' })).toString('base64url');
  const { origin, page } = await openManager(t, {
    qrData: {
      passkeyStage: 'challenge', passkeyOpenUrl: `https://web.whatsapp.com/#wapk=${proof}`, passkeyCode: '123456',
      passkeyExpiresInMs: 12_000,
    },
  });
  await page.clock.install();
  await openPairing(page, origin);
  const passkey = page.getByRole('dialog', { name: 'Chave de acesso (passkey)' });
  await passkey.getByText('123456', { exact: true }).waitFor();
  const { promise: requested, resolve: markRequested } = deferred();
  const { promise: response, resolve: sendResponse } = deferred();
  t.after(sendResponse);
  await page.route('**/instance/qr', async (route) => {
    markRequested();
    await response;
    await route.continue();
  });
  await page.clock.fastForward(12_500);
  await requested;
  await page.getByText('A chave de acesso expirou. Atualize para tentar novamente.', { exact: true }).waitFor();
  assert.equal(await passkey.getByRole('button', { name: 'Abrir WhatsApp Web' }).count(), 0);
  sendResponse();
  await passkey.getByRole('button', { name: 'Abrir WhatsApp Web' }).waitFor();
});

test('keeps a refreshed passkey when an older poll fails', { timeout: 20_000 }, async (t) => {
  const { origin, page } = await openManager(t, {
    qrData: (reads) => ({
      passkeyStage: 'challenge',
      passkeyCode: reads === 1 ? '123456' : '654321',
      passkeyExpiresInMs: reads === 1 ? 12_000 : 90_000,
    }),
  });
  await page.clock.install();
  await openPairing(page, origin);
  await page.getByText('123456', { exact: true }).waitFor();
  const { promise: requested, resolve: markRequested } = deferred();
  const { promise: response, resolve: sendResponse } = deferred();
  t.after(sendResponse);
  await page.route('**/instance/qr', async (route) => {
    markRequested();
    await response;
    await route.fulfill({ status: 502, json: { error: 'Falha na consulta anterior' } });
  }, { times: 1 });
  await page.clock.fastForward(12_500);
  await requested;
  await page.getByRole('button', { name: 'Atualizar QR Code' }).click();
  await page.getByText('654321', { exact: true }).waitFor();
  const oldResponse = page.waitForResponse((item) => item.url().endsWith('/instance/qr') && item.status() === 502);
  sendResponse();
  await (await oldResponse).finished();
  await assert.rejects(page.getByText('Não foi possível atualizar a chave de acesso.', { exact: true }).waitFor({ timeout: 600 }), { name: 'TimeoutError' });
  assert.ok(await page.getByText('654321', { exact: true }).isVisible());
});

test('keeps a legacy passkey usable during a slow poll without an explicit deadline', { timeout: 20_000 }, async (t) => {
  const proof = Buffer.from(JSON.stringify({ t: 'fixture-only', b: 'https://pairing.example.test' })).toString('base64url');
  const { origin, page } = await openManager(t, {
    qrData: { passkeyStage: 'challenge', passkeyOpenUrl: `https://web.whatsapp.com/#wapk=${proof}` },
  });
  await page.clock.install();
  await openPairing(page, origin);
  const button = page.getByRole('button', { name: 'Abrir WhatsApp Web' });
  await button.waitFor();
  const { promise: requested, resolve: markRequested } = deferred();
  const { promise: response, resolve: sendResponse } = deferred();
  t.after(sendResponse);
  await page.route('**/instance/qr', async (route) => {
    markRequested();
    await response;
    await route.continue();
  });
  await page.clock.fastForward(31_000);
  await requested;
  assert.ok(await button.isEnabled());
  sendResponse();
});

test('confirms pairing while the QR request is still waiting', { timeout: 20_000 }, async (t) => {
  const qrcode = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
  const { origin, page, connectFixture } = await openManager(t, { qrData: { qrcode } });
  await page.clock.install();
  await openPairing(page, origin);
  await page.getByAltText('QR Code', { exact: true }).waitFor();
  const { promise: requested, resolve: markRequested } = deferred();
  const { promise: response, resolve: sendResponse } = deferred();
  t.after(sendResponse);
  await page.route('**/instance/qr', async (route) => {
    markRequested();
    await response;
    await route.continue();
  });
  await page.clock.fastForward(10_500);
  await requested;
  connectFixture();
  await page.clock.fastForward(5_500);
  await page.getByRole('dialog', { name: 'Conectado com Sucesso!' }).waitFor();
  const lateResponse = page.waitForResponse((item) => item.url().endsWith('/instance/qr'));
  sendResponse();
  await (await lateResponse).finished();
  await assert.rejects(page.getByAltText('QR Code', { exact: true }).waitFor({ timeout: 600 }), { name: 'TimeoutError' });
});

test('omits the refresh toast when the pairing modal was closed', { timeout: 20_000 }, async (t) => {
  const qrcode = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
  const { origin, page } = await openManager(t, { qrData: { qrcode } });
  await page.addInitScript(() => {
    // This scenario drives refresh from the button, with periodic polling disabled.
    window.setInterval = () => 0;
  });
  await openPairing(page, origin);
  await page.getByAltText('QR Code', { exact: true }).waitFor();
  const { promise: requested, resolve: markRequested } = deferred();
  const { promise: response, resolve: sendResponse } = deferred();
  t.after(sendResponse);
  await page.route('**/instance/all', async (route) => {
    markRequested();
    await response;
    await route.continue();
  }, { times: 1 });
  await page.getByRole('button', { name: 'Atualizar QR Code' }).click();
  await requested;
  await page.keyboard.press('Escape');
  await page.getByRole('dialog', { name: 'Conectar WhatsApp' }).waitFor({ state: 'hidden' });
  const lateResponse = page.waitForResponse((item) => item.url().endsWith('/instance/all'));
  sendResponse();
  await (await lateResponse).finished();
  await assert.rejects(page.getByText('QR Code atualizado!', { exact: true }).waitFor({ timeout: 600 }), { name: 'TimeoutError' });
});

test('allows refreshing a second instance while the first request is finishing', { timeout: 20_000 }, async (t) => {
  const qrcode = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
  const { origin, page, connectFixture } = await openManager(t, { qrData: { qrcode }, instances: [instance, other] });
  await page.goto(`${origin}/manager/instances`);
  const qr = page.getByAltText('QR Code', { exact: true });
  const refresh = page.getByRole('button', { name: 'Atualizar QR Code' });
  const openInstance = async (target) => {
    const heading = page.getByRole('heading', { name: target.name, exact: true });
    await page.locator('div.group').filter({ has: heading }).getByRole('button', { name: 'Conectar', exact: true }).click();
    await page.locator('form').getByRole('button', { name: 'Conectar', exact: true }).click();
    await qr.waitFor();
  };
  await openInstance(instance);
  const { promise: requested, resolve: markRequested } = deferred();
  const { promise: response, resolve: sendResponse } = deferred();
  t.after(sendResponse);
  await page.route('**/instance/qr', async (route) => {
    markRequested();
    await response;
    await route.continue();
  }, { times: 1 });
  await refresh.click();
  await requested;
  connectFixture();
  const confirmed = page.getByRole('dialog', { name: 'Conectado com Sucesso!' });
  await confirmed.waitFor();
  await page.keyboard.press('Escape');
  await confirmed.waitFor({ state: 'hidden' });
  await openInstance(other);
  assert.ok(await refresh.isEnabled({ timeout: 1000 }));
  sendResponse();
});

test('renders a standard QR code from the current server response', async (t) => {
  const qrcode = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
  const { origin, page } = await openManager(t, { qrData: { qrcode, code: 'fixture-code' } });
  await openPairing(page, origin);
  const image = page.getByRole('dialog', { name: 'Conectar WhatsApp' }).getByAltText('QR Code');
  await image.waitFor();
  assert.equal(await image.getAttribute('src'), qrcode);
});

test('keeps the phone pairing code while refreshing the QR image', async (t) => {
  const qrcode = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
  const { origin, page } = await openManager(t, { qrData: (reads) => ({ qrcode: `${qrcode}#${reads}` }) });
  await page.clock.install();
  await openPairing(page, origin, '+15555550101');
  const dialog = page.getByRole('dialog', { name: 'Conectar WhatsApp' });
  await dialog.getByText('ABCD-1234', { exact: true }).waitFor();
  await page.clock.fastForward(10_500);
  await dialog.locator('img[alt="QR Code"][src$="#2"]').waitFor();
  await dialog.getByText('ABCD-1234', { exact: true }).waitFor();
});

test('replaces an expired QR when the server cannot refresh it', async (t) => {
  const qrcode = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
  const { origin, page } = await openManager(t, { qrData: (reads) => reads === 1 ? { qrcode } : undefined });
  await page.clock.install();
  await openPairing(page, origin);
  const dialog = page.getByRole('dialog', { name: 'Conectar WhatsApp' });
  await dialog.getByAltText('QR Code').waitFor();
  await page.clock.fastForward(10_500);
  await dialog.getByText('Aguardando QR Code...', { exact: true }).waitFor();
  assert.equal(await dialog.getByAltText('QR Code').count(), 0);
});
