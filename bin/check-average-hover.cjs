const fs = require('fs');
const assert = require('assert/strict');
const {chromium} = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
(async () => {
  const browser = await chromium.launch({headless:true, executablePath:process.env.CHROMIUM_PATH,
    args:process.env.TEST_LOCAL_HTML==='1'?['--disable-web-security']:[]});
  try {
    const page = await browser.newPage({viewport:{width:1280,height:900}});
    const errors=[];
    page.on('pageerror', e=>errors.push(e.message));
    page.on('requestfailed', r=>console.log('REQUEST FAILED',r.url(),r.failure()));
    if(process.env.TEST_LOCAL_HTML==='1') await page.route('**/buscrawl/accessibility-averages', route=>route.fulfill({contentType:'text/html; charset=utf-8',body:fs.readFileSync('src/main/resources/dashboard/accessibility-averages.html')}));
    await page.goto('http://192.168.0.120/buscrawl/accessibility-averages');
    await page.waitForFunction(()=>typeof metadata!=='undefined'&&metadata?.slug==='stop-12078').catch(async e=>{console.log(errors,await page.locator('#status').textContent());throw e;});
    await page.locator('#time').selectOption('0500');
    await page.locator('#canvas').scrollIntoViewIfNeeded();
    for(const level of [10,11,14]) {
      await page.evaluate(z=>{zoom=z;draw();},level);
      await page.waitForFunction(()=>[...images].some(([url,im])=>url.includes('/weekday/0500/')&&im.complete&&im.naturalWidth));
      await page.waitForTimeout(500);
      const points=await page.evaluate(()=>{
        const out={},rect=$('canvas').getBoundingClientRect();
        for(let y=60;y<rect.height-20;y+=8)for(let x=70;x<rect.width-70;x+=8){
          hoverPoint={x:rect.left+x,y:rect.top+y};updateHover();
          const text=$('hover').textContent;
          if(text.startsWith('Среднее время:')&&!out.filled)out.filled={...hoverPoint,text};
          if(text==='Нет данных в этой точке'&&!out.empty)out.empty={...hoverPoint,text};
          if(out.filled&&out.empty)return out;
        }
        return out;
      });
      assert(points.filled,`No readable heatmap at zoom ${level}`);
      for(const point of Object.values(points)){
        await page.mouse.move(point.x,point.y);
        assert.equal(await page.locator('#hover').textContent(),point.text);
      }
      console.log(JSON.stringify({zoom:level,...points}));
    }
    await page.mouse.move(0,0);
    assert.equal(await page.locator('#hover').textContent(),'Наведите курсор на цвет карты');
    assert.deepEqual(errors,[]);
  } finally {await browser.close();}
})().catch(e=>{console.error(e);process.exit(1);});
