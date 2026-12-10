#!/usr/bin/env python3
"""Builds docs/explainer.html (single self-contained file) from explainer/template.html,
the diagram of the previous version and the logo/font assets."""
import re, base64, os, sys
here=os.path.dirname(os.path.abspath(__file__))
dia=open(os.path.join(here,'diagram.svg')).read()
t=open(os.path.join(here,'template.html')).read()
def b64(f,mime): return 'data:%s;base64,%s'%(mime,base64.b64encode(open(os.path.join(here,'assets',f),'rb').read()).decode())
for k,f,m in [('FONT_INTER_400','Inter-Regular.woff2','font/woff2'),('FONT_INTER_600','Inter-SemiBold.woff2','font/woff2'),
  ('FONT_INTER_700','Inter-Bold.woff2','font/woff2'),('FONT_POPPINS_600','Poppins-SemiBold.woff2','font/woff2'),
  ('LOGO_LIGHT','logo-light.png','image/png'),('LOGO_DARK','logo-dark.png','image/png')]:
    t=t.replace('{{%s}}'%k,b64(f,m))
import subprocess;subprocess.run([sys.executable,os.path.join(here,'arch.py')],check=True)
t=t.replace('{{DIAGRAM}}',dia).replace('{{ARCH}}',open(os.path.join(here,'arch.svg')).read())
open(os.path.join(here,'..','explainer.html'),'w').write(t)
print('ok',len(t)//1024,'KB')
