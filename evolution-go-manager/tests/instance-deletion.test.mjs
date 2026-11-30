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
const operationId = '10a4b179-971f-4d32-8a45-eb3ed8c3d5a1';
const location = `/instance/qr-delete/${instance.id}/${operationId}`;
const pending = { data: { outcome: 'unlink-pending', unlinkPending: true, operationId } };
const completed = { data: { outcome: 'deleted', unlinkPending: false } };
let browser;

before(async () => {
  browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
});
after(async () => {
  await browser?.close();
});

async function openManager(testContext, { initialDelete = 'pending', qrData } = {}) {
  const requests = [];
  let deleted = false;
  let receiptStatus = 202;
  const server = createServer(async (request, response) => {
    const path = new URL(request.url, 'http://fixture').pathname;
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
    requests.push({ method: request.method, path });
    const json = (status, body, headers) => {
      response.writeHead(status, { 'Content-Type': 'application/json', ...headers });
      response.end(JSON.stringify(body));
    };
    if (path === '/license/status') return json(200, { status: 'active' });
    if (path === '/instance/all') return json(200, { message: 'success', data: deleted ? [] : [instance] });
    if (path === `/instance/info/${instance.id}` && !deleted) return json(200, { message: 'success', data: instance });
    if (path === '/instance/connect') return json(200, { message: 'success', data: {} });
    if (path === '/instance/qr' && qrData) return json(200, { message: 'success', data: qrData });
    if (path === `/instance/delete/${instance.id}` && request.method === 'DELETE') {
      deleted = true;
      if (initialDelete === 'legacy') return json(200, { message: 'success' });
      if (initialDelete === 'malformed') return json(202, pending, { Location: 'https://unrelated.invalid/receipt' });
      if (initialDelete === 'no-location') return json(202, pending);
      if (initialDelete === 'absolute') return json(202, pending, { Location: `${origin}${location}` });
      return json(202, pending, { Location: location });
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
  const page = await context.newPage();
  await page.route('**/*', (route) => {
    if (new URL(route.request().url()).origin === origin) return route.continue();
    return route.abort();
  });
  await page.addInitScript((apiUrl) => {
    localStorage.setItem('evolution-auth', JSON.stringify({
      state: { apiUrl, apiKey: 'manager-fixture-key', isAuthenticated: true, licenseState: 'licensed' },
      version: 0,
    }));
  }, origin);
  page.setDefaultTimeout(6000);
  return { origin, page, requests, setReceiptStatus: (status) => { receiptStatus = status; } };
}

async function deleteFromList(page, origin) {
  await page.goto(`${origin}/manager/instances`);
  await page.getByRole('heading', { name: instance.name }).waitFor();
  await page.locator('button:has(svg.lucide-trash-2)').click();
  await page.getByPlaceholder(instance.name).fill(instance.name);
  await page.getByRole('dialog').getByRole('button', { name: 'Remover Instância', exact: true }).click();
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

test('rejects an unexpected receipt address without reporting success', async (t) => {
  const { origin, page, requests } = await openManager(t, { initialDelete: 'malformed' });
  await deleteFromList(page, origin);
  await page.getByText('O endereço do recibo da exclusão é inválido.', { exact: true }).waitFor();
  assert.equal(await page.getByText(/removida com sucesso|deletada!/).count(), 0);
  assert.equal(requests.filter(({ path }) => path === location).length, 0);
});

async function openPairing(page, origin) {
  await page.goto(`${origin}/manager/instances`);
  await page.getByRole('button', { name: 'Conectar', exact: true }).click();
  await page.locator('form').getByRole('button', { name: 'Conectar', exact: true }).click();
}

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

test('renders a standard QR code from the current server response', async (t) => {
  const qrcode = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
  const { origin, page } = await openManager(t, { qrData: { qrcode, code: 'fixture-code' } });
  await openPairing(page, origin);
  const image = page.getByRole('dialog', { name: 'Conectar WhatsApp' }).getByAltText('QR Code');
  await image.waitFor();
  assert.equal(await image.getAttribute('src'), qrcode);
});
