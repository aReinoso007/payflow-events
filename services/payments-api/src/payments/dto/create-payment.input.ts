import { Field, Float, InputType } from '@nestjs/graphql';
import { IsEmail, IsPositive, IsString, Length } from 'class-validator';

@InputType()
export class CreatePaymentInput {
  @Field(() => Float)
  @IsPositive()
  amount: number;

  @Field()
  @IsString()
  @Length(3, 3)
  currency: string;

  @Field()
  @IsEmail()
  payerEmail: string;

  @Field()
  @IsString()
  merchantId: string;
}
