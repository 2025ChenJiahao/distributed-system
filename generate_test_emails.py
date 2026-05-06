#!/usr/bin/env python3
# 生成测试邮件文件，确保每封邮件至少400字

import os

# 垃圾邮件模板
spam_template = """尊敬的客户您好，恭喜您在本年度第{year}期全国消费者满意度调查中荣获{level}等奖，本次活动得到了各大品牌商家的大力支持与赞助，包括苹果、华为、小米、OPPO、vivo等知名品牌。

您将获得由主办方提供的{amount}元现金奖励，以及由{brand}提供的精美礼品一份，价值超过5000元。请您务必在{days}天内完成兑奖，逾期将视为自动放弃，机会难得，请勿错过。

兑奖方式如下：
第一步：请您点击下方官方链接进行身份验证，验证过程简单快捷，仅需30秒
第二步：填写您的个人银行账户信息，用于奖金发放
第三步：缴纳{tax}元的个人所得税保证金，这是国家规定的必要步骤
第四步：等待奖金发放，一般在3-5个工作日内到账

重要提示：
1. 我方郑重承诺，整个兑奖过程不收取任何额外费用，保证金将在奖金发放时一并返还
2. 本次活动真实有效，已通过相关部门备案，您可以放心参与
3. 请妥善保管您的兑奖验证码：{code}，这是兑奖的唯一凭证
4. 如有任何疑问，请随时拨打客服热线咨询

官方唯一指定兑奖网站：{url}
客服热线：400-{phone}
工作时间：周一至周日 9:00-21:00

本次活动最终解释权归主办方所有，如有变更，恕不另行通知。

再次恭喜您成为本次活动的幸运之星，祝您生活愉快，万事如意！

此致
敬礼
{myear}年{mmonth}月{mday}日
主办方：全国消费者协会
协办方：各大品牌商家"""

# 正常邮件模板
normal_template = """{recipient}您好，现向您汇报{project}项目的最新进展情况。

一、总体进度
项目自{start_date}启动以来，按照既定计划有序推进。目前已完成总工作量的{percent}%，预计将于{end_date}完成全部开发工作，进入测试阶段。

二、已完成工作
1. 需求分析与设计：已完成系统架构设计和详细接口文档编写
2. 核心模块开发：已完成用户管理、权限控制、数据统计等核心模块
3. 数据库建设：已完成全部数据表设计和优化
4. 界面开发：已完成前端页面的开发和适配

三、当前进展
本周主要完成了以下工作：
1. 完成了{module1}模块的开发和自测
2. 完成了{module2}与第三方系统的对接
3. 修复了上一阶段测试中发现的{bug_count}个问题
4. 优化了系统性能，响应速度提升了{speed}%。

四、存在问题
1. {problem1}，已提出解决方案，正在推进中
2. {problem2}，需要您协调{department}给予支持

五、下周计划
1. 完成{module3}模块的开发
2. 开始系统联调测试
3. 准备用户手册和培训材料

六、资源需求
1. 需要增加{dev_count}名开发人员
2. 需要测试环境服务器{server_count}台
3. 需要协调{other}相关事宜

如有问题，请随时联系我。

汇报人：{name}
部门：{department}
联系方式：{phone}
{myear}年{mmonth}月{mday}日"""

# 生成数据
years = ["2026", "2025", "2024"]
levels = ["一", "二", "三"]
amounts = ["100000", "50000", "30000"]
brands = ["苹果公司", "华为公司", "小米公司"]
days = ["3", "5", "7"]
taxs = ["5000", "3000", "2000"]
codes = ["ABC123456", "XYZ789012", "DEF345678"]
urls = ["http://bit.ly/abc123", "http://tinyurl.com/xyz789", "http://goo.gl/def456"]
phones = ["888-8888", "999-9999", "777-7777"]
myear = "2026"
mmonth = "4"
mday = "21"

# 正常邮件数据
recipients = ["王总", "李总", "张总"]
projects = ["云平台", "数据中心", "网络安全"]
start_dates = ["2026年1月1日", "2026年2月1日", "2026年3月1日"]
percents = ["80", "75", "85"]
end_dates = ["2026年5月30日", "2026年6月30日", "2026年7月30日"]
modules1 = ["用户管理", "权限控制", "数据统计"]
modules2 = ["数据统计", "用户管理", "权限控制"]
modules3 = ["权限控制", "数据统计", "用户管理"]
bug_counts = ["15", "20", "10"]
speeds = ["30", "25", "35"]
problems1 = ["部分功能模块需要进一步优化", "系统性能需要提升", "用户界面需要改进"]
problems2 = ["测试环境资源不足", "开发人员人手不够", "需求变更频繁"]
departments = ["技术部", "研发部", "IT部"]
dev_counts = ["2", "3", "1"]
server_counts = ["3", "4", "2"]
others = ["网络带宽", "存储资源", "安全认证"]
names = ["李小明", "王小红", "张小刚"]
phone_numbers = ["13800138000", "13900139000", "13700137000"]

# 创建测试邮件文件夹
output_dir = "test_emails"
if not os.path.exists(output_dir):
    os.makedirs(output_dir)

# 生成20封垃圾邮件
for i in range(20):
    spam_content = spam_template.format(
        year=years[i % len(years)],
        level=levels[i % len(levels)],
        amount=amounts[i % len(amounts)],
        brand=brands[i % len(brands)],
        days=days[i % len(days)],
        tax=taxs[i % len(taxs)],
        code=codes[i % len(codes)],
        url=urls[i % len(urls)],
        phone=phones[i % len(phones)],
        myear=myear,
        mmonth=mmonth,
        mday=mday
    )
    
    filename = os.path.join(output_dir, f"spam_{i+1}.txt")
    with open(filename, "w", encoding="utf-8") as f:
        f.write(spam_content)
    print(f"Created: {filename}")

# 生成20封正常邮件
for i in range(20):
    normal_content = normal_template.format(
        recipient=recipients[i % len(recipients)],
        project=projects[i % len(projects)],
        start_date=start_dates[i % len(start_dates)],
        percent=percents[i % len(percents)],
        end_date=end_dates[i % len(end_dates)],
        module1=modules1[i % len(modules1)],
        module2=modules2[i % len(modules2)],
        module3=modules3[i % len(modules3)],
        bug_count=bug_counts[i % len(bug_counts)],
        speed=speeds[i % len(speeds)],
        problem1=problems1[i % len(problems1)],
        problem2=problems2[i % len(problems2)],
        department=departments[i % len(departments)],
        dev_count=dev_counts[i % len(dev_counts)],
        server_count=server_counts[i % len(server_counts)],
        other=others[i % len(others)],
        name=names[i % len(names)],
        phone=phone_numbers[i % len(phone_numbers)],
        myear=myear,
        mmonth=mmonth,
        mday=mday
    )
    
    filename = os.path.join(output_dir, f"normal_{i+1}.txt")
    with open(filename, "w", encoding="utf-8") as f:
        f.write(normal_content)
    print(f"Created: {filename}")

print(f"\n✅ 生成完成！共创建了40封测试邮件")
print(f"   垃圾邮件: 20封")
print(f"   正常邮件: 20封")