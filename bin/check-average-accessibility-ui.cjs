const {chromium} = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
(async () => {
  const browser = await chromium.launch({headless:true, executablePath:process.env.CHROMIUM_PATH});
  try {
    const page = await browser.newPage({viewport:{width:1280,height:900}});
    const errors=[];
    page.on('pageerror', e=>errors.push(e.message));
    await page.goto(process.env.BUS_WEB_URL || 'http://192.168.0.120/buscrawl/accessibility-averages');
    await page.waitForFunction(()=>document.querySelector('#origin').options.length>100);
    const origins=await page.locator('#origin option').count();
    await page.waitForFunction(()=>document.querySelector('#progress-all')?.textContent.includes('/'));
    const progress=await page.locator('#progress-current').textContent();
    if(!progress.includes('%')) throw Error('Current origin progress missing');
    if(await page.locator('#time option').count()!==96) throw Error('Not all quarter-hours available');
    await page.locator('#search').fill('Тасма');
    if(await page.locator('#origin option').count()<1) throw Error('Russian search failed');
    await page.locator('#time').selectOption('2345');
    await page.locator('#kind').selectOption('weekend');
    await page.locator('#plus').click();
    await page.locator('#minus').click();
    await page.setViewportSize({width:390,height:844});
    if(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+2)) throw Error('Mobile horizontal overflow');
    await page.screenshot({path:'target/average-accessibility-mobile.png'});
    if(errors.length) throw Error(errors.join('\n'));
    console.log(JSON.stringify({origins,quarterHours:96,progress,russianSearch:true,zoomControls:true,mobile:true,pageErrors:errors}));
  } finally { await browser.close(); }
})().catch(e=>{console.error(e);process.exit(1);});
